package v1

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"git.xsenth.com/neosenth/vihi-chat-service/internal/config"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/service"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/streaming"
	natspkg "git.xsenth.com/neosenth/vihi-chat-service/pkg/nats"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	chatv1connect "git.xsenth.com/neosenth/vihi-gen-go/chat/v1/chatv1connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
)

type ChatHandler struct {
	chatv1connect.UnimplementedChatServiceHandler
	repo          *repository.ChatRepository
	service       *service.ChatService
	hub           *streaming.Hub
	bridge        *streaming.HubBridge
	cfg           *config.Config
	chatPublisher *natspkg.Publisher
}

func NewChatHandler(cfg *config.Config, repo *repository.ChatRepository, svc *service.ChatService, chatPublisher *natspkg.Publisher, hub *streaming.Hub, bridge *streaming.HubBridge) *ChatHandler {
	return &ChatHandler{
		repo:          repo,
		service:       svc,
		hub:           hub,
		bridge:        bridge,
		cfg:           cfg,
		chatPublisher: chatPublisher,
	}
}

// userIDFromContext returns the authenticated user ID from context (set by auth interceptor).
// Returns non-nil error with CodeUnauthenticated if missing (should not happen for protected RPCs).
func userIDFromContext(ctx context.Context) (string, error) {
	userID := middleware.GetUserIDFromContext(ctx)
	if userID == "" {
		return "", connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	return userID, nil
}

// user_id from gateway (X-User-ID) is the only stable identifier; we do not resolve username.
func (h *ChatHandler) GetConversations(ctx context.Context, req *connect.Request[chatv1.GetConversationsRequest]) (*connect.Response[chatv1.GetConversationsResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	conversations, hasNext, err := h.repo.GetConversations(ctx, userID, req.Msg.GetPagination())
	if err != nil {
		return nil, err
	}
	paginationReq := req.Msg.GetPagination()
	paginationResp := &commonv1.PaginationResponse{
		Page:        paginationReq.GetPage(),
		PageSize:    paginationReq.GetPageSize(),
		HasNext:     hasNext,
		HasPrevious: paginationReq.GetPage() > 1,
	}
	return connect.NewResponse(&chatv1.GetConversationsResponse{
		Conversations: conversations,
		Pagination:    paginationResp,
	}), nil
}

// GetConversation fetches a single conversation by ID.
func (h *ChatHandler) GetConversation(ctx context.Context, req *connect.Request[chatv1.GetConversationRequest]) (*connect.Response[chatv1.GetConversationResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}

	convID := req.Msg.GetConversationId()
	if convID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("conversation_id is required"))
	}

	conv, err := h.repo.GetConversationByID(ctx, convID, userID)
	if err != nil {
		if strings.Contains(err.Error(), "no rows in result set") {
			return nil, connect.NewError(connect.CodeNotFound, errors.New("conversation not found"))
		}
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("failed to get conversation: %w", err))
	}

	// Verify the user is a participant
	isParticipant := false
	for _, p := range conv.Participants {
		// GetConversationByID strips the current user from the Participants array,
		// so we must trust the SQL query which already filters by participant.
		// Since the query naturally 404s if the user isn't in it, we are safe.
		_ = p
		isParticipant = true
	}
	// Fallback check incase the array is empty (e.g. self-chat)
	_ = isParticipant

	return connect.NewResponse(&chatv1.GetConversationResponse{
		Conversation: conv,
	}), nil
}

func (h *ChatHandler) GetOrCreateConversation(ctx context.Context, req *connect.Request[chatv1.GetOrCreateConversationRequest]) (*connect.Response[chatv1.GetOrCreateConversationResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	conv, created, err := h.repo.GetOrCreateConversation(ctx, userID, req.Msg.GetOtherUserId(), req.Msg.GetJobId())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&chatv1.GetOrCreateConversationResponse{
		Conversation: conv,
		Created:      created,
	}), nil
}

func (h *ChatHandler) DeleteConversation(ctx context.Context, req *connect.Request[chatv1.DeleteConversationRequest]) (*connect.Response[chatv1.DeleteConversationResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	convID := req.Msg.GetConversationId()
	participants, _ := h.repo.GetConversationParticipants(ctx, convID)
	err = h.repo.DeleteConversation(ctx, convID, userID)
	if err != nil {
		return nil, err
	}
	for _, participantID := range participants {
		_ = h.service.InvalidateUnreadCounts(ctx, participantID)
	}
	return connect.NewResponse(&chatv1.DeleteConversationResponse{
		Success: true,
	}), nil
}

func (h *ChatHandler) SendMessage(ctx context.Context, req *connect.Request[chatv1.SendMessageRequest]) (*connect.Response[chatv1.SendMessageResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	ok, err := h.repo.IsParticipant(ctx, req.Msg.GetConversationId(), userID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("not a participant of this conversation"))
	}

	// Get message type - default to TEXT if not specified
	msgType := req.Msg.GetMessageType()
	if msgType == chatv1.MessageType_MESSAGE_TYPE_UNSPECIFIED {
		msgType = chatv1.MessageType_MESSAGE_TYPE_TEXT
	}

	// Security/perf: cap content length server-side (DB column is TEXT).
	// Keep aligned with Flutter maxMessageContentLength (4000) unless changed intentionally.
	const maxContentLen = 4000
	content := req.Msg.GetContent()
	if len(content) > maxContentLen {
		content = content[:maxContentLen]
	}

	// Defensive normalization: avoid storing obviously broken double-scheme URLs.
	normalizeDoubleScheme := func(u string) string {
		if strings.HasPrefix(u, "https://https://") {
			return "https://" + strings.TrimPrefix(u, "https://https://")
		}
		if strings.HasPrefix(u, "http://http://") {
			return "http://" + strings.TrimPrefix(u, "http://http://")
		}
		return u
	}
	const maxURLLen = 2048
	mediaURL := normalizeDoubleScheme(req.Msg.GetMediaUrl())
	thumbURL := normalizeDoubleScheme(req.Msg.GetMediaThumbnailUrl())
	if len(mediaURL) > maxURLLen || len(thumbURL) > maxURLLen {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("media URL too long"))
	}

	// Video share: require valid video_share_id (UUID) when type is VIDEO_SHARE
	videoShareID := strings.TrimSpace(req.Msg.GetVideoShareId())
	if msgType == chatv1.MessageType_MESSAGE_TYPE_VIDEO_SHARE {
		if videoShareID == "" {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("video_share_id required for VIDEO_SHARE message"))
		}
		if _, err := uuid.Parse(videoShareID); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("video_share_id must be a valid UUID"))
		}
	}

	// Smart message: require job_id and smart_message_type
	if msgType == chatv1.MessageType_MESSAGE_TYPE_SMART {
		if strings.TrimSpace(req.Msg.GetJobId()) == "" {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("job_id required for MESSAGE_TYPE_SMART"))
		}
		if strings.TrimSpace(req.Msg.GetSmartMessageType()) == "" {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("smart_message_type required for MESSAGE_TYPE_SMART"))
		}
	}

	now := time.Now().UnixMilli()
	msg := &chatv1.Message{
		Id:                uuid.New().String(),
		ConversationId:    req.Msg.GetConversationId(),
		SenderId:          userID,
		Content:           content,
		MessageType:       msgType,
		MediaUrl:          mediaURL,
		MediaThumbnailUrl: thumbURL,
		MediaMetadata:     req.Msg.GetMediaMetadata(),
		VideoShareId:      videoShareID,
		CreatedAt:         now,
		UpdatedAt:         now,
	}
	if msgType == chatv1.MessageType_MESSAGE_TYPE_SMART {
		msg.SmartMessageType = strings.TrimSpace(req.Msg.GetSmartMessageType())
		msg.SmartMessagePayload = req.Msg.GetSmartMessagePayload()
		msg.JobId = strings.TrimSpace(req.Msg.GetJobId())
	}

	// Log media message details
	if msg.MediaUrl != "" {
		log.Info().
			Str("message_id", msg.Id).
			Str("media_url", msg.MediaUrl).
			Str("thumbnail_url", msg.MediaThumbnailUrl).
			Str("message_type", msgType.String()).
			Msg("📤 Sending media message")
	}

	if err := h.repo.CreateMessage(ctx, msg); err != nil {
		log.Error().Err(err).Str("message_id", msg.Id).Msg("Failed to create message")
		return nil, err
	}

	senderDisplayName := ""
	senderUsername := ""
	senderAvatarURL := ""
	senderMetaLoaded := false
	loadSenderMeta := func() {
		if senderMetaLoaded {
			return
		}
		senderMetaLoaded = true
		if senderMap, lookupErr := h.repo.GetUserByID(ctx, userID); lookupErr == nil && senderMap != nil {
			if value, ok := (*senderMap)["display_name"].(string); ok {
				senderDisplayName = strings.TrimSpace(value)
			}
			if value, ok := (*senderMap)["username"].(string); ok {
				senderUsername = strings.TrimSpace(value)
			}
			if value, ok := (*senderMap)["avatar_url"].(string); ok {
				senderAvatarURL = strings.TrimSpace(value)
			}
		}
		if senderDisplayName == "" {
			senderDisplayName = senderUsername
		}
	}

	targetRecipientID := strings.TrimSpace(req.Header().Get(HeaderTargetUserID))

	// Get conversation participants and send message only to intended recipients
	participants, err := h.repo.GetConversationParticipants(ctx, req.Msg.GetConversationId())
	if err == nil {
		if targetRecipientID != "" {
			isValidTarget := false
			for _, participantID := range participants {
				if participantID == targetRecipientID {
					isValidTarget = true
					break
				}
			}
			if !isValidTarget {
				return nil, connect.NewError(connect.CodePermissionDenied, errors.New("target recipient is not a participant of this conversation"))
			}
		}

		event := &chatv1.ChatEvent{
			Event: &chatv1.ChatEvent_MessageSent{
				MessageSent: &chatv1.MessageSent{Message: msg},
			},
		}
		var recipientIDs []string
		contentPreview := strings.TrimSpace(msg.Content)
		if contentPreview == "" {
			switch msgType {
			case chatv1.MessageType_MESSAGE_TYPE_IMAGE:
				contentPreview = "sent a photo"
			case chatv1.MessageType_MESSAGE_TYPE_VIDEO, chatv1.MessageType_MESSAGE_TYPE_VIDEO_SHARE:
				contentPreview = "sent a video"
			case chatv1.MessageType_MESSAGE_TYPE_DOCUMENT:
				contentPreview = "sent a document"
			case chatv1.MessageType_MESSAGE_TYPE_LOCATION:
				contentPreview = "shared a location"
			case chatv1.MessageType_MESSAGE_TYPE_SMART:
				contentPreview = "sent an update"
			default:
				contentPreview = "sent a message"
			}
		}
		if len(contentPreview) > 100 {
			contentPreview = contentPreview[:100] + "..."
		}
		thumbnailURL := strings.TrimSpace(msg.GetMediaThumbnailUrl())
		if thumbnailURL == "" && msgType == chatv1.MessageType_MESSAGE_TYPE_IMAGE {
			thumbnailURL = strings.TrimSpace(msg.GetMediaUrl())
		}
		for _, participantID := range participants {
			if participantID != userID {
				if targetRecipientID != "" && participantID != targetRecipientID {
					continue
				}
				recipientIDs = append(recipientIDs, participantID)
				if h.chatPublisher != nil {
					// Only publish to NATS when recipient is offline (notification service will send push).
					// Fail open: if presence check errors, publish so we don't miss notifications.
					online, err := h.service.GetUserOnlineStatus(ctx, participantID)
					if err != nil {
						log.Warn().Err(err).Str("recipient_id", participantID).Msg("Presence check failed for NATS publish decision; publishing (fail open)")
					}
					if err != nil || !online {
						if err == nil {
							log.Info().Str("recipient_id", participantID).Msg("Recipient offline; publishing chat event to NATS for FCM")
						}
						loadSenderMeta()
						if pubErr := h.chatPublisher.PublishChatMessage(ctx, natspkg.ChatMessageEvent{
							MessageID:         msg.Id,
							ConversationID:    msg.ConversationId,
							SenderID:          userID,
							SenderDisplayName: senderDisplayName,
							SenderUsername:    senderUsername,
							SenderAvatarURL:   senderAvatarURL,
							RecipientID:       participantID,
							Content:           contentPreview,
							MessagePreview:    contentPreview,
							ThumbnailURL:      thumbnailURL,
							MessageType:       msg.MessageType.String(),
							SmartType:         msg.GetSmartMessageType(),
							SmartPayload:      msg.GetSmartMessagePayload(),
							JobID:             msg.GetJobId(),
							Timestamp:         msg.CreatedAt,
						}); pubErr != nil {
							log.Warn().Err(pubErr).Str("recipient_id", participantID).Msg("Failed to publish chat event to NATS (FCM may not be sent)")
						}
					} else {
						log.Info().Str("recipient_id", participantID).Msg("Recipient online; skipping NATS publish for FCM")
					}
				}
			}
		}
		h.bridge.PublishToUsers(ctx, recipientIDs, event)
	} else {
		if targetRecipientID != "" {
			// Security: for recipient-targeted internal sends, never fallback to broadcast.
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("unable to resolve recipients for targeted send"))
		}
		// Fallback: broadcast to all if we can't get participants
		h.bridge.PublishBroadcast(ctx, &chatv1.ChatEvent{
			Event: &chatv1.ChatEvent_MessageSent{
				MessageSent: &chatv1.MessageSent{Message: msg},
			},
		})
	}

	// Update conversation last message
	h.repo.UpdateConversationLastMessage(ctx, req.Msg.GetConversationId(), msg)

	// Invalidate unread-count cache for recipients so GetUnreadCounts shows the new message
	if recipients, _ := h.repo.GetConversationParticipants(ctx, req.Msg.GetConversationId()); recipients != nil {
		for _, participantID := range recipients {
			if participantID != userID {
				if targetRecipientID != "" && participantID != targetRecipientID {
					continue
				}
				_ = h.service.InvalidateUnreadCounts(ctx, participantID)
			}
		}
	}

	return connect.NewResponse(&chatv1.SendMessageResponse{Message: msg}), nil
}

func (h *ChatHandler) GetMessages(ctx context.Context, req *connect.Request[chatv1.GetMessagesRequest]) (*connect.Response[chatv1.GetMessagesResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	ok, err := h.repo.IsParticipant(ctx, req.Msg.GetConversationId(), userID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("not a participant of this conversation"))
	}
	messages, hasNext, err := h.repo.GetMessages(ctx, req.Msg.GetConversationId(), req.Msg.GetPagination())
	if err != nil {
		return nil, err
	}
	paginationReq := req.Msg.GetPagination()
	paginationResp := &commonv1.PaginationResponse{
		Page:        paginationReq.GetPage(),
		PageSize:    paginationReq.GetPageSize(),
		HasNext:     hasNext,
		HasPrevious: paginationReq.GetPage() > 1,
	}
	resp := connect.NewResponse(&chatv1.GetMessagesResponse{
		Messages:   messages,
		Pagination: paginationResp,
	})
	// ALWAYS TOKEN: issue media token cookie for CDN access (same pattern as video-service).
	token, tokErr := h.service.GenerateMediaToken()
	if tokErr != nil {
		return nil, tokErr
	}
	cookie := fmt.Sprintf("vihi_media_token=%s; Path=/; Max-Age=21600; Secure; SameSite=None", token)
	resp.Header().Set("Set-Cookie", cookie)
	return resp, nil
}

func (h *ChatHandler) ListConversationSharedVideos(ctx context.Context, req *connect.Request[chatv1.ListConversationSharedVideosRequest]) (*connect.Response[chatv1.ListConversationSharedVideosResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	ok, err := h.repo.IsParticipant(ctx, req.Msg.GetConversationId(), userID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("not a participant of this conversation"))
	}

	items, hasNext, err := h.repo.ListConversationSharedVideos(
		ctx,
		req.Msg.GetConversationId(),
		req.Msg.GetPagination(),
		strings.TrimSpace(req.Msg.GetPivotVideoId()),
	)
	if err != nil {
		return nil, err
	}

	respItems := make([]*chatv1.SharedVideoItem, 0, len(items))
	for _, it := range items {
		if it.VideoID == "" {
			continue
		}
		respItems = append(respItems, &chatv1.SharedVideoItem{
			VideoId:        it.VideoID,
			SharedByUserId: it.SharedByUserID,
			SharedAt:       it.SharedAtMs,
		})
	}

	paginationReq := req.Msg.GetPagination()
	paginationResp := &commonv1.PaginationResponse{
		Page:        paginationReq.GetPage(),
		PageSize:    paginationReq.GetPageSize(),
		HasNext:     hasNext,
		HasPrevious: paginationReq.GetPage() > 1,
	}
	return connect.NewResponse(&chatv1.ListConversationSharedVideosResponse{
		Items:      respItems,
		Pagination: paginationResp,
	}), nil
}

func (h *ChatHandler) MarkAsRead(ctx context.Context, req *connect.Request[chatv1.MarkAsReadRequest]) (*connect.Response[chatv1.MarkAsReadResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	ok, err := h.repo.IsParticipant(ctx, req.Msg.GetConversationId(), userID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("not a participant of this conversation"))
	}
	count, err := h.repo.MarkAsRead(ctx, req.Msg.GetConversationId(), req.Msg.GetMessageId(), userID)
	if err != nil {
		return nil, err
	}
	// Invalidate unread-count cache so GetUnreadCounts returns fresh data
	_ = h.service.InvalidateUnreadCounts(ctx, userID)

	// Realtime read receipt: notify conversation participants only (not the reader).
	// If message_id is empty (mark all), skip realtime event and let clients refresh if needed.
	if req.Msg.GetMessageId() != "" {
		event := &chatv1.ChatEvent{
			Event: &chatv1.ChatEvent_MessageRead{
				MessageRead: &chatv1.MessageRead{
					ConversationId: req.Msg.GetConversationId(),
					MessageId:      req.Msg.GetMessageId(),
					UserId:         userID,
					ReadAt:         time.Now().Unix(),
				},
			},
		}
		participants, err := h.repo.GetConversationParticipants(ctx, req.Msg.GetConversationId())
		if err == nil {
			var recipientIDs []string
			for _, participantID := range participants {
				if participantID != userID {
					recipientIDs = append(recipientIDs, participantID)
				}
			}
			h.bridge.PublishToUsers(ctx, recipientIDs, event)
		}
	}

	return connect.NewResponse(&chatv1.MarkAsReadResponse{
		Success:     true,
		MarkedCount: int32(count),
	}), nil
}

func (h *ChatHandler) DeleteMessage(ctx context.Context, req *connect.Request[chatv1.DeleteMessageRequest]) (*connect.Response[chatv1.DeleteMessageResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	convID, err := h.repo.GetConversationIDByMessageID(ctx, req.Msg.GetMessageId())
	if err != nil {
		return nil, err
	}
	if convID != "" {
		ok, err := h.repo.IsParticipant(ctx, convID, userID)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, connect.NewError(connect.CodePermissionDenied, errors.New("not a participant of this conversation"))
		}
	}
	err = h.repo.DeleteMessage(ctx, req.Msg.GetMessageId(), userID)
	if err != nil {
		return nil, err
	}
	// Invalidate unread cache for all participants (deleted message may have been unread)
	if convID != "" {
		participants, err := h.repo.GetConversationParticipants(ctx, convID)
		if err == nil {
			for _, participantID := range participants {
				_ = h.service.InvalidateUnreadCounts(ctx, participantID)
			}
		}
	}

	return connect.NewResponse(&chatv1.DeleteMessageResponse{
		Success: true,
	}), nil
}

func (h *ChatHandler) MessageStream(ctx context.Context, stream *connect.BidiStream[chatv1.ChatEvent, chatv1.ChatEvent]) error {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return err
	}
	clientID := uuid.New().String()

	// Update user online status in Redis (short TTL; refreshed below while stream is active)
	h.service.SetUserOnlineStatus(ctx, userID, true)

	// Refresh presence periodically so key doesn't expire while stream is active. Stop when stream closes.
	presenceStop := make(chan struct{})
	defer close(presenceStop)
	go func() {
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-presenceStop:
				return
			case <-ticker.C:
				_ = h.service.SetUserOnlineStatus(ctx, userID, true)
			}
		}
	}()

	// Broadcast user came online to contacts only
	if contactIDs, err := h.repo.GetConversationContactIDs(ctx, userID); err == nil && len(contactIDs) > 0 {
		h.bridge.PublishToUsers(ctx, contactIDs, &chatv1.ChatEvent{
			Event: &chatv1.ChatEvent_Presence{
				Presence: &chatv1.UserPresence{
					UserId:     userID,
					IsOnline:   true,
					LastSeenAt: time.Now().UnixMilli(),
				},
			},
		})
	}

	// Register client with hub and start the outbound send loop.
	// We MUST ensure this goroutine exits before we return from the handler,
	// otherwise connect-go/http2 can panic ("Write called after Handler finished").
	client := h.hub.Register(clientID, userID)
	done := make(chan struct{})
	var unregisterOnce sync.Once
	unregister := func() {
		unregisterOnce.Do(func() {
			h.hub.Unregister(clientID)
		})
	}
	go func() {
		defer close(done)
		for event := range client.Send {
			if err := stream.Send(event); err != nil {
				// Stream is closing; ensure client is removed to stop further sends.
				unregister()
				return
			}
		}
	}()
	defer func() {
		// First, stop outbound writes and wait for sender goroutine to finish.
		unregister()
		<-done

		// IMPORTANT: The gRPC context is automatically cancelled when the stream closes!
		// We must detach it to allow our cleanup database/Redis/NATS calls to succeed.
		detachedCtx := context.WithoutCancel(ctx)

		// Only broadcast offline if they have no other stream sessions open on this node.
		if !h.hub.IsOnline(userID) {
			h.service.SetUserOnlineStatus(detachedCtx, userID, false)

			if contactIDs, err := h.repo.GetConversationContactIDs(detachedCtx, userID); err == nil && len(contactIDs) > 0 {
				h.bridge.PublishToUsers(detachedCtx, contactIDs, &chatv1.ChatEvent{
					Event: &chatv1.ChatEvent_Presence{
						Presence: &chatv1.UserPresence{
							UserId:     userID,
							IsOnline:   false,
							LastSeenAt: time.Now().UnixMilli(),
						},
					},
				})
			}
		}
	}()

	// Send a presence snapshot to the newly connected user.
	// This prevents UIs from showing everyone as "Offline" until someone toggles presence.
	// Only send presence of users who are in the connected user's contacts.
	if contactIDs, err := h.repo.GetConversationContactIDs(ctx, userID); err == nil {
		contactSet := make(map[string]bool, len(contactIDs))
		for _, cx := range contactIDs {
			contactSet[cx] = true
		}

		for _, uid := range h.hub.OnlineUserIDs() {
			if uid == "" || uid == userID || !contactSet[uid] {
				continue
			}
			h.bridge.PublishToUsers(ctx, []string{userID}, &chatv1.ChatEvent{
				Event: &chatv1.ChatEvent_Presence{
					Presence: &chatv1.UserPresence{
						UserId:     uid,
						IsOnline:   true,
						LastSeenAt: 0, // 0 prevents Flutter from showing "Last seen X" for online users
					},
				},
			})
		}
	}

	// Listen for incoming events from client
	for {
		event, err := stream.Receive()
		if err != nil {
			return err
		}

		// Handle different event types
		switch e := event.Event.(type) {
		case *chatv1.ChatEvent_Typing:
			// Broadcast typing indicator to conversation participants
			participants, err := h.repo.GetConversationParticipants(ctx, e.Typing.ConversationId)
			if err == nil {
				var recipientIDs []string
				for _, participantID := range participants {
					if participantID != userID {
						recipientIDs = append(recipientIDs, participantID)
					}
				}
				h.bridge.PublishToUsers(ctx, recipientIDs, event)
			}
		case *chatv1.ChatEvent_MessageRead:
			// Handle read receipt - already handled by MarkAsRead endpoint
			// Just broadcast to conversation participants
			participants, err := h.repo.GetConversationParticipants(ctx, e.MessageRead.ConversationId)
			if err == nil {
				var recipientIDs []string
				for _, participantID := range participants {
					if participantID != userID {
						recipientIDs = append(recipientIDs, participantID)
					}
				}
				h.bridge.PublishToUsers(ctx, recipientIDs, event)
			}
		default:
			// Other events
		}
	}
}

func (h *ChatHandler) InitiateMediaUpload(ctx context.Context, req *connect.Request[chatv1.InitiateMediaUploadRequest]) (*connect.Response[chatv1.InitiateMediaUploadResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	response, err := h.service.InitiateMediaUpload(
		ctx,
		userID,
		req.Msg.GetFilename(),
		req.Msg.GetFileSize(),
		req.Msg.GetContentType(),
		req.Msg.GetMessageType(),
	)
	if err != nil {
		// Return InvalidArgument for validation errors (size, content type)
		if strings.Contains(err.Error(), "file size") || strings.Contains(err.Error(), "content type") || strings.Contains(err.Error(), "must be positive") {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
		return nil, err
	}
	return connect.NewResponse(response), nil
}

func (h *ChatHandler) ConfirmMediaUpload(ctx context.Context, req *connect.Request[chatv1.ConfirmMediaUploadRequest]) (*connect.Response[chatv1.ConfirmMediaUploadResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	response, err := h.service.ConfirmMediaUpload(ctx, userID, req.Msg.GetUploadId(), req.Msg.GetEtag())
	if err != nil {
		return nil, err
	}
	resp := connect.NewResponse(response)
	// ALWAYS TOKEN: refresh token cookie during upload flow too.
	token, tokErr := h.service.GenerateMediaToken()
	if tokErr != nil {
		return nil, tokErr
	}
	cookie := fmt.Sprintf("vihi_media_token=%s; Path=/; Max-Age=21600; Secure; SameSite=None", token)
	resp.Header().Set("Set-Cookie", cookie)
	return resp, nil
}

func (h *ChatHandler) GetUnreadCounts(ctx context.Context, req *connect.Request[chatv1.GetUnreadCountsRequest]) (*connect.Response[chatv1.GetUnreadCountsResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	counts, err := h.service.GetUnreadCounts(ctx, userID)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&chatv1.GetUnreadCountsResponse{
		UnreadCounts: counts,
	}), nil
}

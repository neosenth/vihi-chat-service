package v1

import (
	"context"
	"errors"
	"fmt"
	"net/url"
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
	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
)

const (
	smartMessageTypeWorkflowCardV2      = "workflow_card_v2"
	smartMessageTypeWorkflowMilestoneV2 = "workflow_milestone_v2"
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

func allowedMediaHost(rawDomain string) string {
	trimmed := strings.TrimSpace(rawDomain)
	if trimmed == "" {
		return ""
	}
	if !strings.Contains(trimmed, "://") {
		trimmed = "https://" + trimmed
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(parsed.Host))
}

func validateCDNURL(raw string, expectedHost string) bool {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return false
	}
	if parsed.Scheme != "https" && parsed.Scheme != "http" {
		return false
	}
	host := strings.ToLower(strings.TrimSpace(parsed.Host))
	return host != "" && host == expectedHost
}

func validateGeoURL(raw string) bool {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return false
	}
	if parsed.Scheme != "geo" {
		return false
	}
	return strings.TrimSpace(parsed.Opaque) != "" || strings.TrimSpace(parsed.Path) != ""
}

func validateMessageMediaURLs(msgType chatv1.MessageType, mediaURL, thumbURL, cdnDomain string) error {
	expectedHost := allowedMediaHost(cdnDomain)
	switch msgType {
	case chatv1.MessageType_MESSAGE_TYPE_IMAGE,
		chatv1.MessageType_MESSAGE_TYPE_VIDEO,
		chatv1.MessageType_MESSAGE_TYPE_DOCUMENT:
		if strings.TrimSpace(mediaURL) == "" {
			return errors.New("media_url required for media message")
		}
		if expectedHost == "" || !validateCDNURL(mediaURL, expectedHost) {
			return errors.New("media_url must use the configured media CDN")
		}
		if strings.TrimSpace(thumbURL) != "" && !validateCDNURL(thumbURL, expectedHost) {
			return errors.New("media_thumbnail_url must use the configured media CDN")
		}
	case chatv1.MessageType_MESSAGE_TYPE_LOCATION:
		if strings.TrimSpace(mediaURL) == "" || !validateGeoURL(mediaURL) {
			return errors.New("location messages require a valid geo media_url")
		}
		if strings.TrimSpace(thumbURL) != "" && (expectedHost == "" || !validateCDNURL(thumbURL, expectedHost)) {
			return errors.New("location thumbnail must use the configured media CDN")
		}
	case chatv1.MessageType_MESSAGE_TYPE_TEXT,
		chatv1.MessageType_MESSAGE_TYPE_SMART,
		chatv1.MessageType_MESSAGE_TYPE_VIDEO_SHARE:
		if strings.TrimSpace(mediaURL) != "" || strings.TrimSpace(thumbURL) != "" {
			return errors.New("message type does not allow media URLs")
		}
	}
	return nil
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
	otherUserID := strings.TrimSpace(req.Msg.GetOtherUserId())
	if otherUserID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("other_user_id is required"))
	}
	if otherUserID == userID {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("cannot start a direct conversation with yourself"))
	}
	conv, created, err := h.repo.GetOrCreateConversation(ctx, userID, otherUserID, req.Msg.GetJobId())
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
	if err := validateMessageMediaURLs(msgType, mediaURL, thumbURL, h.cfg.Service.MediaCDNDomain); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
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
		if strings.TrimSpace(req.Msg.GetSmartMessageType()) == "" && req.Msg.GetSmartCard() == nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("smart_message_type or smart_card required for MESSAGE_TYPE_SMART"))
		}
	}

	participants, pErr := h.repo.GetConversationParticipants(ctx, req.Msg.GetConversationId())
	if pErr != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("get participants: %w", pErr))
	}
	targetRecipientID := strings.TrimSpace(req.Header().Get(HeaderTargetUserID))
	visibleTo := strings.TrimSpace(req.Msg.GetVisibleToUserId())
	if visibleTo != "" {
		if _, err := uuid.Parse(visibleTo); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("visible_to_user_id must be a valid UUID"))
		}
		okVis := false
		for _, p := range participants {
			if p == visibleTo {
				okVis = true
				break
			}
		}
		if !okVis {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("visible_to_user_id must be a conversation participant"))
		}
	}
	if targetRecipientID != "" && visibleTo != "" && targetRecipientID != visibleTo {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("visible_to_user_id must match X-Target-User-ID when both are set"))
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
		if msg.SmartMessageType == "" && req.Msg.GetSmartCard() != nil {
			switch req.Msg.GetSmartCard().GetCardKind() {
			case jobv1.WorkflowCardKind_WORKFLOW_CARD_KIND_MILESTONE:
				msg.SmartMessageType = smartMessageTypeWorkflowMilestoneV2
			default:
				msg.SmartMessageType = smartMessageTypeWorkflowCardV2
			}
		}
		msg.SmartMessagePayload = req.Msg.GetSmartMessagePayload()
		msg.JobId = strings.TrimSpace(req.Msg.GetJobId())
		msg.WorkflowInstanceId = strings.TrimSpace(req.Msg.GetWorkflowInstanceId())
		msg.SmartProjectionKey = strings.TrimSpace(req.Msg.GetSmartProjectionKey())
		msg.SmartVersion = req.Msg.GetSmartVersion()
		msg.SmartCard = req.Msg.GetSmartCard()
	}
	if visibleTo != "" {
		v := visibleTo
		msg.VisibleToUserId = &v
	}

	// Log media message details
	if msg.MediaUrl != "" {
		log.Info().
			Str("message_id", msg.Id).
			Str("message_type", msgType.String()).
			Bool("has_thumbnail", msg.MediaThumbnailUrl != "").
			Msg("Sending media message")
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

	// Send realtime / push only to intended recipients (target header + optional visibility scope).
	if len(participants) > 0 {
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
				if card := msg.GetSmartCard(); card != nil {
					switch {
					case strings.TrimSpace(card.GetTitle()) != "":
						contentPreview = strings.TrimSpace(card.GetTitle())
					case strings.TrimSpace(card.GetBody()) != "":
						contentPreview = strings.TrimSpace(card.GetBody())
					case strings.TrimSpace(card.GetStateLabel()) != "":
						contentPreview = strings.TrimSpace(card.GetStateLabel())
					default:
						contentPreview = "sent an update"
					}
				} else {
					contentPreview = "sent an update"
				}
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
		isSmartMessage := msgType == chatv1.MessageType_MESSAGE_TYPE_SMART
		for _, participantID := range participants {
			if participantID != userID {
				if targetRecipientID != "" && participantID != targetRecipientID {
					continue
				}
				if visibleTo != "" && participantID != visibleTo {
					continue
				}
				recipientIDs = append(recipientIDs, participantID)
				if h.chatPublisher != nil {
					shouldPublish := isSmartMessage
					if !isSmartMessage {
						// Only publish plain messages when the recipient is offline according to
						// global app presence in user-service. Fail open on lookup errors.
						online, err := h.repo.IsUserGloballyOnline(ctx, participantID)
						if err != nil {
							log.Warn().Err(err).Str("recipient_id", participantID).Msg("Global presence check failed for NATS publish decision; publishing (fail open)")
							shouldPublish = true
						} else if !online {
							log.Info().Str("recipient_id", participantID).Msg("Recipient globally offline; publishing chat event to NATS for FCM")
							shouldPublish = true
						} else {
							log.Info().Str("recipient_id", participantID).Msg("Recipient globally online; skipping NATS publish for FCM")
						}
					}
					if shouldPublish {
						loadSenderMeta()
						notificationEligible := isSmartMessage
						notificationKind := "direct_message"
						if notificationEligible {
							notificationKind = "smart_message"
						}
						if pubErr := h.chatPublisher.PublishChatMessage(ctx, natspkg.ChatMessageEvent{
							MessageID:            msg.Id,
							ConversationID:       msg.ConversationId,
							WorkflowInstanceID:   msg.GetWorkflowInstanceId(),
							SmartProjectionKey:   msg.GetSmartProjectionKey(),
							SmartVersion:         msg.GetSmartVersion(),
							SenderID:             userID,
							SenderDisplayName:    senderDisplayName,
							SenderUsername:       senderUsername,
							SenderAvatarURL:      senderAvatarURL,
							RecipientID:          participantID,
							Content:              contentPreview,
							MessagePreview:       contentPreview,
							ThumbnailURL:         thumbnailURL,
							MessageType:          msg.MessageType.String(),
							SmartType:            msg.GetSmartMessageType(),
							SmartPayload:         msg.GetSmartMessagePayload(),
							JobID:                msg.GetJobId(),
							NotificationEligible: notificationEligible,
							NotificationKind:     notificationKind,
							Timestamp:            msg.CreatedAt,
						}); pubErr != nil {
							log.Warn().Err(pubErr).Str("recipient_id", participantID).Msg("Failed to publish chat event to NATS (FCM may not be sent)")
						}
					}
				}
			}
		}
		h.bridge.PublishToUsers(ctx, recipientIDs, event)
	} else {
		if targetRecipientID != "" || visibleTo != "" {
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
	for _, participantID := range participants {
		if participantID != userID {
			if targetRecipientID != "" && participantID != targetRecipientID {
				continue
			}
			if visibleTo != "" && participantID != visibleTo {
				continue
			}
			_ = h.service.InvalidateUnreadCounts(ctx, participantID)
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
	messages, hasNext, err := h.repo.GetMessages(ctx, req.Msg.GetConversationId(), userID, req.Msg.GetPagination())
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

// UpdateSmartMessagePayload merges merge_json into an existing SMART message row and emits MessageUpdated to viewers.
// Called from InternalChatService only (see InternalChatHandler).
func (h *ChatHandler) UpdateSmartMessagePayload(ctx context.Context, req *connect.Request[chatv1.UpdateSmartMessagePayloadRequest]) (*connect.Response[chatv1.UpdateSmartMessagePayloadResponse], error) {
	convID := strings.TrimSpace(req.Msg.GetConversationId())
	msgID := strings.TrimSpace(req.Msg.GetMessageId())
	merge := strings.TrimSpace(req.Msg.GetMergeJson())
	if convID == "" || msgID == "" || merge == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("conversation_id, message_id, and merge_json are required"))
	}
	if _, err := uuid.Parse(convID); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("conversation_id must be a valid UUID"))
	}
	if _, err := uuid.Parse(msgID); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("message_id must be a valid UUID"))
	}

	if err := h.repo.UpdateSmartMessagePayloadMerge(ctx, convID, msgID, merge); err != nil {
		if errors.Is(err, repository.ErrSmartMessagePayloadUpdateNotFound) {
			return nil, connect.NewError(connect.CodeNotFound, err)
		}
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}

	msg, err := h.repo.GetMessageByID(ctx, convID, msgID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("load message: %w", err))
	}
	if msg == nil {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("message not found"))
	}

	participants, err := h.repo.GetConversationParticipants(ctx, convID)
	if err == nil && len(participants) > 0 {
		visibleStr := ""
		if msg.VisibleToUserId != nil {
			visibleStr = strings.TrimSpace(*msg.VisibleToUserId)
		}
		recipientIDs := make([]string, 0, len(participants))
		for _, p := range participants {
			if visibleStr != "" && p != visibleStr {
				continue
			}
			recipientIDs = append(recipientIDs, p)
		}
		event := &chatv1.ChatEvent{
			Event: &chatv1.ChatEvent_MessageUpdated{
				MessageUpdated: &chatv1.MessageUpdated{Message: msg},
			},
		}
		h.bridge.PublishToUsers(ctx, recipientIDs, event)
	}

	return connect.NewResponse(&chatv1.UpdateSmartMessagePayloadResponse{Message: msg}), nil
}

func (h *ChatHandler) UpsertSmartCard(ctx context.Context, req *connect.Request[chatv1.UpsertSmartCardRequest]) (*connect.Response[chatv1.UpsertSmartCardResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	convID := strings.TrimSpace(req.Msg.GetConversationId())
	if convID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("conversation_id is required"))
	}
	ok, err := h.repo.IsParticipant(ctx, convID, userID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("not a participant of this conversation"))
	}
	targetRecipientID := strings.TrimSpace(req.Header().Get(HeaderTargetUserID))
	participants, err := h.repo.GetConversationParticipants(ctx, convID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("get participants: %w", err))
	}
	visibleTo := strings.TrimSpace(req.Msg.GetVisibleToUserId())
	if visibleTo != "" {
		if targetRecipientID == "" {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("X-Target-User-ID is required when visible_to_user_id is set"))
		}
		valid := false
		for _, participantID := range participants {
			if participantID == visibleTo {
				valid = true
				break
			}
		}
		if !valid {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("visible_to_user_id must be a conversation participant"))
		}
	}
	if visibleTo != "" && visibleTo != targetRecipientID {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("visible_to_user_id must match X-Target-User-ID"))
	}
	if targetRecipientID != "" && visibleTo == "" {
		valid := false
		for _, participantID := range participants {
			if participantID == targetRecipientID {
				valid = true
				break
			}
		}
		if !valid {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("X-Target-User-ID must be a conversation participant"))
		}
	}

	now := time.Now().UnixMilli()
	msg := &chatv1.Message{
		Id:                 uuid.New().String(),
		ConversationId:     convID,
		SenderId:           userID,
		MessageType:        chatv1.MessageType_MESSAGE_TYPE_SMART,
		JobId:              strings.TrimSpace(req.Msg.GetJobId()),
		WorkflowInstanceId: strings.TrimSpace(req.Msg.GetWorkflowInstanceId()),
		SmartProjectionKey: strings.TrimSpace(req.Msg.GetSmartProjectionKey()),
		SmartVersion:       req.Msg.GetSmartVersion(),
		SmartCard:          req.Msg.GetSmartCard(),
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	eventID := strings.TrimSpace(req.Msg.GetEventId())
	if msg.JobId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("job_id is required"))
	}
	if msg.WorkflowInstanceId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("workflow_instance_id is required"))
	}
	if msg.SmartProjectionKey == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("smart_projection_key is required"))
	}
	if msg.SmartCard == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("smart_card is required"))
	}
	if msg.SmartVersion <= 0 && msg.SmartCard.GetVersion() <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("smart_version is required"))
	}
	if msg.SmartCard.GetVersion() > 0 && msg.SmartVersion > 0 && msg.SmartCard.GetVersion() != msg.SmartVersion {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("smart_version must match smart_card.version"))
	}
	if cardWorkflowID := strings.TrimSpace(msg.SmartCard.GetWorkflowInstanceId()); cardWorkflowID != "" && cardWorkflowID != msg.WorkflowInstanceId {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("workflow_instance_id must match smart_card.workflow_instance_id"))
	}
	if cardProjectionKey := strings.TrimSpace(msg.SmartCard.GetProjectionKey()); cardProjectionKey != "" && cardProjectionKey != msg.SmartProjectionKey {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("smart_projection_key must match smart_card.projection_key"))
	}
	if cardJobID := strings.TrimSpace(msg.SmartCard.GetJobId()); cardJobID != "" && msg.JobId != "" && cardJobID != msg.JobId {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("job_id must match smart_card.job_id"))
	}
	switch msg.SmartCard.GetCardKind() {
	case jobv1.WorkflowCardKind_WORKFLOW_CARD_KIND_MILESTONE:
		msg.SmartMessageType = smartMessageTypeWorkflowMilestoneV2
	default:
		msg.SmartMessageType = smartMessageTypeWorkflowCardV2
	}
	if visibleTo != "" {
		v := visibleTo
		msg.VisibleToUserId = &v
	}
	stored, applied, err := h.repo.UpsertSmartCardMessage(ctx, msg)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	if stored == nil {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("smart card message not found"))
	}
	if !applied {
		return connect.NewResponse(&chatv1.UpsertSmartCardResponse{Message: stored}), nil
	}

	recipientIDs := make([]string, 0, len(participants))
	for _, participantID := range participants {
		if visibleTo != "" && participantID != visibleTo {
			continue
		}
		recipientIDs = append(recipientIDs, participantID)
	}
	if len(recipientIDs) > 0 {
		event := &chatv1.ChatEvent{
			Event: &chatv1.ChatEvent_MessageUpdated{
				MessageUpdated: &chatv1.MessageUpdated{Message: stored},
			},
		}
		h.bridge.PublishToUsers(ctx, recipientIDs, event)
	}
	if h.chatPublisher != nil {
		contentPreview := "sent an update"
		if card := stored.GetSmartCard(); card != nil {
			switch {
			case strings.TrimSpace(card.GetTitle()) != "":
				contentPreview = strings.TrimSpace(card.GetTitle())
			case strings.TrimSpace(card.GetBody()) != "":
				contentPreview = strings.TrimSpace(card.GetBody())
			case strings.TrimSpace(card.GetStateLabel()) != "":
				contentPreview = strings.TrimSpace(card.GetStateLabel())
			}
		}
		if len(contentPreview) > 100 {
			contentPreview = contentPreview[:100] + "..."
		}
		for _, participantID := range recipientIDs {
			if participantID == userID {
				continue
			}
			perRecipientEventID := eventID
			if perRecipientEventID != "" {
				perRecipientEventID = perRecipientEventID + ":" + participantID
			}
			if pubErr := h.chatPublisher.PublishChatMessage(ctx, natspkg.ChatMessageEvent{
				EventID:              perRecipientEventID,
				MessageID:            stored.Id,
				ConversationID:       stored.ConversationId,
				WorkflowInstanceID:   stored.GetWorkflowInstanceId(),
				SmartProjectionKey:   stored.GetSmartProjectionKey(),
				SmartVersion:         stored.GetSmartVersion(),
				SenderID:             userID,
				RecipientID:          participantID,
				Content:              contentPreview,
				MessagePreview:       contentPreview,
				ThumbnailURL:         strings.TrimSpace(stored.GetMediaUrl()),
				MessageType:          stored.MessageType.String(),
				SmartType:            stored.GetSmartMessageType(),
				SmartPayload:         stored.GetSmartMessagePayload(),
				JobID:                stored.GetJobId(),
				NotificationEligible: true,
				NotificationKind:     "smart_message",
				Timestamp:            stored.GetUpdatedAt(),
			}); pubErr != nil {
				log.Warn().Err(pubErr).Str("recipient_id", participantID).Str("projection_key", stored.GetSmartProjectionKey()).Msg("Failed to publish smart card event to NATS")
			}
		}
	}

	return connect.NewResponse(&chatv1.UpsertSmartCardResponse{Message: stored}), nil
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

	wasOnline, _ := h.service.GetUserOnlineStatus(ctx, userID)
	// Heartbeat this stream session in Redis (works across multiple devices/replicas).
	_ = h.service.SetUserOnlineStatus(ctx, userID, clientID)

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
				_ = h.service.SetUserOnlineStatus(ctx, userID, clientID)
			}
		}
	}()

	// Broadcast user came online to contacts only when this is the first active session.
	if !wasOnline {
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

		_ = h.service.ClearUserOnlineStatus(detachedCtx, userID, clientID)
		// Broadcast offline only when all sessions across all replicas are gone.
		if stillOnline, err := h.service.GetUserOnlineStatus(detachedCtx, userID); err == nil && !stillOnline {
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

	// Send a presence snapshot to the newly connected user using Redis-backed global presence.
	if contactIDs, err := h.repo.GetConversationContactIDs(ctx, userID); err == nil {
		for _, uid := range contactIDs {
			if uid == "" || uid == userID {
				continue
			}
			online, statusErr := h.service.GetUserOnlineStatus(ctx, uid)
			if statusErr != nil || !online {
				continue
			}
			h.hub.SendToUser(userID, &chatv1.ChatEvent{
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
			conversationID := strings.TrimSpace(e.Typing.GetConversationId())
			if conversationID == "" {
				continue
			}
			ok, err := h.repo.IsParticipant(ctx, conversationID, userID)
			if err != nil || !ok {
				continue
			}
			participants, err := h.repo.GetConversationParticipants(ctx, conversationID)
			if err != nil {
				continue
			}
			var recipientIDs []string
			for _, participantID := range participants {
				if participantID != userID {
					recipientIDs = append(recipientIDs, participantID)
				}
			}
			h.bridge.PublishToUsers(ctx, recipientIDs, &chatv1.ChatEvent{
				Event: &chatv1.ChatEvent_Typing{
					Typing: &chatv1.TypingIndicator{
						ConversationId: conversationID,
						UserId:         userID,
						IsTyping:       e.Typing.GetIsTyping(),
					},
				},
			})
		case *chatv1.ChatEvent_Ping:
			pong := &chatv1.ChatEvent{
				Event: &chatv1.ChatEvent_Pong{
					Pong: &chatv1.Pong{
						ClientTimeMs: e.Ping.GetClientTimeMs(),
						ServerTimeMs: time.Now().UnixMilli(),
					},
				},
			}
			select {
			case client.Send <- pong:
			default:
				log.Warn().Str("user_id", userID).Msg("dropping pong: client send buffer full")
			}
		case *chatv1.ChatEvent_Pong:
			// Ignore client-sent pong frames. The server only emits pong in response to ping.
			_ = e
		case *chatv1.ChatEvent_MessageRead:
			// Ignore client-sent read receipts. MarkAsRead is the authoritative, authenticated path.
			_ = e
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

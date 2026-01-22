package v1

import (
	"context"
	"strings"
	"sync"
	"time"

	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/config"
	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/repository"
	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/service"
	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/streaming"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	chatv1connect "git.xsenth.com/neosenth/vihi-gen-go/chat/v1/chatv1connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
)

type ChatHandler struct {
	chatv1connect.UnimplementedChatServiceHandler
	repo    *repository.ChatRepository
	service *service.ChatService
	hub     *streaming.Hub
	cfg     *config.Config
}

func NewChatHandler(cfg *config.Config) *ChatHandler {
	repo := repository.New(cfg)
	service := service.New(repo)
	hub := streaming.NewHub()

	return &ChatHandler{
		repo:    repo,
		service: service,
		hub:     hub,
		cfg:     cfg,
	}
}

// getUserIDFromRequest extracts user ID from request headers
func getUserIDFromRequest[T any](req *connect.Request[T]) string {
	userID := req.Header().Get("X-User-ID")
	if userID == "" {
		return "user123" // Default fallback - will be replaced by actual username
	}
	return userID
}

// resolveUserID normalizes a caller identifier to the canonical users.id.
//
// Clients sometimes (legacy) send username instead of id. For realtime presence,
// we want to broadcast a stable id so other clients can match consistently.
func (h *ChatHandler) resolveUserID(ctx context.Context, raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "user123"
	}
	// If it's already a user id, keep it.
	if _, err := h.repo.GetUserByID(ctx, raw); err == nil {
		return raw
	}
	// Otherwise, try to treat it as username.
	if id, err := h.repo.GetUserIDByUsername(ctx, raw); err == nil && id != "" {
		return id
	}
	return raw
}

func (h *ChatHandler) GetConversations(ctx context.Context, req *connect.Request[chatv1.GetConversationsRequest]) (*connect.Response[chatv1.GetConversationsResponse], error) {
	userID := getUserIDFromRequest(req)
	conversations, err := h.repo.GetConversations(ctx, userID, req.Msg.GetPagination())
	if err != nil {
		return nil, err
	}
	paginationReq := req.Msg.GetPagination()
	paginationResp := &commonv1.PaginationResponse{
		Limit:   paginationReq.GetLimit(),
		Offset:  paginationReq.GetOffset(),
		HasMore: false, // TODO: calculate based on results
	}
	return connect.NewResponse(&chatv1.GetConversationsResponse{
		Conversations: conversations,
		Pagination:    paginationResp,
	}), nil
}

func (h *ChatHandler) GetOrCreateConversation(ctx context.Context, req *connect.Request[chatv1.GetOrCreateConversationRequest]) (*connect.Response[chatv1.GetOrCreateConversationResponse], error) {
	userID := getUserIDFromRequest(req)
	conv, created, err := h.repo.GetOrCreateConversation(ctx, userID, req.Msg.GetOtherUserId())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&chatv1.GetOrCreateConversationResponse{
		Conversation: conv,
		Created:      created,
	}), nil
}

func (h *ChatHandler) SendMessage(ctx context.Context, req *connect.Request[chatv1.SendMessageRequest]) (*connect.Response[chatv1.SendMessageResponse], error) {
	userID := getUserIDFromRequest(req)

	// Get message type - default to TEXT if not specified
	msgType := req.Msg.GetMessageType()
	if msgType == chatv1.MessageType_MESSAGE_TYPE_UNSPECIFIED {
		msgType = chatv1.MessageType_MESSAGE_TYPE_TEXT
	}

	now := time.Now().UnixMilli()
	msg := &chatv1.Message{
		Id:                uuid.New().String(),
		ConversationId:    req.Msg.GetConversationId(),
		SenderId:          userID,
		Content:           req.Msg.GetContent(),
		MessageType:       msgType,
		MediaUrl:          req.Msg.GetMediaUrl(),
		MediaThumbnailUrl: req.Msg.GetMediaThumbnailUrl(),
		MediaMetadata:     req.Msg.GetMediaMetadata(),
		Location:          req.Msg.GetLocation(),
		Document:          req.Msg.GetDocument(),
		VideoShareId:      req.Msg.GetVideoShareId(),
		ReplyToId:         req.Msg.GetReplyToId(),
		CreatedAt:         now,
		UpdatedAt:         now,
	}

	// Log message details
	if msg.MediaUrl != "" {
		log.Info().
			Str("message_id", msg.Id).
			Str("media_url", msg.MediaUrl).
			Str("thumbnail_url", msg.MediaThumbnailUrl).
			Str("message_type", msgType.String()).
			Msg("📤 Sending media message")
	}
	if msg.Location != nil {
		log.Info().
			Str("message_id", msg.Id).
			Float64("latitude", msg.Location.Latitude).
			Float64("longitude", msg.Location.Longitude).
			Str("place_name", msg.Location.PlaceName).
			Msg("📍 Sending location message")
	}
	if msg.Document != nil {
		log.Info().
			Str("message_id", msg.Id).
			Str("filename", msg.Document.Filename).
			Str("mime_type", msg.Document.MimeType).
			Msg("📄 Sending document message")
	}
	if msg.VideoShareId != "" {
		log.Info().
			Str("message_id", msg.Id).
			Str("video_share_id", msg.VideoShareId).
			Msg("🎬 Sending video share message")
	}

	if err := h.repo.CreateMessage(ctx, msg); err != nil {
		log.Error().Err(err).Str("message_id", msg.Id).Msg("Failed to create message")
		return nil, err
	}

	// Get conversation participants and send message only to them
	participants, err := h.repo.GetConversationParticipants(ctx, req.Msg.GetConversationId())
	if err == nil {
		event := &chatv1.ChatEvent{
			Event: &chatv1.ChatEvent_MessageSent{
				MessageSent: &chatv1.MessageSent{Message: msg},
			},
		}
		// Send to all participants (excluding sender - they already have it)
		for _, participantID := range participants {
			if participantID != userID {
				h.hub.SendToUser(participantID, event)
			}
		}
	} else {
		// Fallback: broadcast to all if we can't get participants
		h.hub.Broadcast(&chatv1.ChatEvent{
			Event: &chatv1.ChatEvent_MessageSent{
				MessageSent: &chatv1.MessageSent{Message: msg},
			},
		})
	}

	// Update conversation last message
	h.repo.UpdateConversationLastMessage(ctx, req.Msg.GetConversationId(), msg)

	return connect.NewResponse(&chatv1.SendMessageResponse{Message: msg}), nil
}

func (h *ChatHandler) GetMessages(ctx context.Context, req *connect.Request[chatv1.GetMessagesRequest]) (*connect.Response[chatv1.GetMessagesResponse], error) {
	messages, err := h.repo.GetMessages(ctx, req.Msg.GetConversationId(), req.Msg.GetPagination())
	if err != nil {
		return nil, err
	}
	paginationReq := req.Msg.GetPagination()
	paginationResp := &commonv1.PaginationResponse{
		Limit:   paginationReq.GetLimit(),
		Offset:  paginationReq.GetOffset(),
		HasMore: false, // TODO: calculate based on results
	}
	return connect.NewResponse(&chatv1.GetMessagesResponse{
		Messages:   messages,
		Pagination: paginationResp,
	}), nil
}

func (h *ChatHandler) MarkAsRead(ctx context.Context, req *connect.Request[chatv1.MarkAsReadRequest]) (*connect.Response[chatv1.MarkAsReadResponse], error) {
	userID := h.resolveUserID(ctx, getUserIDFromRequest(req))
	count, err := h.repo.MarkAsRead(ctx, req.Msg.GetConversationId(), req.Msg.GetMessageId(), userID)
	if err != nil {
		return nil, err
	}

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
			for _, participantID := range participants {
				if participantID != userID {
					h.hub.SendToUser(participantID, event)
				}
			}
		}
	}

	return connect.NewResponse(&chatv1.MarkAsReadResponse{
		Success:     true,
		MarkedCount: int32(count),
	}), nil
}

func (h *ChatHandler) DeleteMessage(ctx context.Context, req *connect.Request[chatv1.DeleteMessageRequest]) (*connect.Response[chatv1.DeleteMessageResponse], error) {
	userID := getUserIDFromRequest(req)

	err := h.repo.DeleteMessage(ctx, req.Msg.GetMessageId(), userID)
	if err != nil {
		return nil, err
	}

	return connect.NewResponse(&chatv1.DeleteMessageResponse{
		Success: true,
	}), nil
}

func (h *ChatHandler) SearchUsers(ctx context.Context, req *connect.Request[chatv1.SearchUsersRequest]) (*connect.Response[chatv1.SearchUsersResponse], error) {
	userID := getUserIDFromRequest(req)
	query := req.Msg.GetQuery()
	limit := req.Msg.GetLimit()
	if limit == 0 {
		limit = 20
	}

	rows, err := h.repo.SearchUsers(ctx, query, limit, userID)
	if err != nil {
		log.Error().Err(err).Str("query", query).Int32("limit", limit).Msg("SearchUsers failed")
		return connect.NewResponse(&chatv1.SearchUsersResponse{Users: nil}), nil
	}

	out := make([]*chatv1.UserSummary, 0, len(rows))
	for _, row := range rows {
		id, _ := row["id"].(string)
		username, _ := row["username"].(string)
		avatarURL, _ := row["avatar_url"].(string)
		if id == "" {
			continue
		}
		out = append(out, &chatv1.UserSummary{
			Id:        id,
			Username:  username,
			AvatarUrl: avatarURL,
		})
	}

	return connect.NewResponse(&chatv1.SearchUsersResponse{Users: out}), nil
}

func (h *ChatHandler) MessageStream(ctx context.Context, stream *connect.BidiStream[chatv1.ChatEvent, chatv1.ChatEvent]) error {
	// Extract user ID from stream headers
	userID := h.resolveUserID(ctx, stream.RequestHeader().Get("X-User-ID"))
	clientID := uuid.New().String()

	// Update user online status in database and Redis
	h.repo.UpdateUserOnlineStatus(ctx, userID, true)
	h.service.SetUserOnlineStatus(ctx, userID, true)

	// Broadcast user came online
	h.hub.Broadcast(&chatv1.ChatEvent{
		Event: &chatv1.ChatEvent_Presence{
			Presence: &chatv1.UserPresence{
				UserId:     userID,
				IsOnline:   true,
				LastSeenAt: time.Now().Unix(),
			},
		},
	})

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

		// Update user offline status when disconnecting (database and Redis)
		h.repo.UpdateUserOnlineStatus(ctx, userID, false)
		h.service.SetUserOnlineStatus(ctx, userID, false)

		// Broadcast user went offline (to OTHER clients only; this client is unregistered now).
		h.hub.Broadcast(&chatv1.ChatEvent{
			Event: &chatv1.ChatEvent_Presence{
				Presence: &chatv1.UserPresence{
					UserId:     userID,
					IsOnline:   false,
					LastSeenAt: time.Now().Unix(),
				},
			},
		})
	}()

	// Send a presence snapshot to the newly connected user.
	// This prevents UIs from showing everyone as "Offline" until someone toggles presence.
	now := time.Now().Unix()
	for _, uid := range h.hub.OnlineUserIDs() {
		if uid == "" || uid == userID {
			continue
		}
		h.hub.SendToUser(userID, &chatv1.ChatEvent{
			Event: &chatv1.ChatEvent_Presence{
				Presence: &chatv1.UserPresence{
					UserId:     uid,
					IsOnline:   true,
					LastSeenAt: now,
				},
			},
		})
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
				for _, participantID := range participants {
					if participantID != userID {
						h.hub.SendToUser(participantID, event)
					}
				}
			}
		case *chatv1.ChatEvent_MessageRead:
			// Handle read receipt - already handled by MarkAsRead endpoint
			// Just broadcast to conversation participants
			participants, err := h.repo.GetConversationParticipants(ctx, e.MessageRead.ConversationId)
			if err == nil {
				for _, participantID := range participants {
					if participantID != userID {
						h.hub.SendToUser(participantID, event)
					}
				}
			}
		default:
			// Other events
		}
	}
}

func (h *ChatHandler) InitiateMediaUpload(ctx context.Context, req *connect.Request[chatv1.InitiateMediaUploadRequest]) (*connect.Response[chatv1.InitiateMediaUploadResponse], error) {
	response, err := h.service.InitiateMediaUpload(
		ctx,
		req.Msg.GetFilename(),
		req.Msg.GetFileSize(),
		req.Msg.GetContentType(),
		req.Msg.GetMessageType(),
	)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(response), nil
}

func (h *ChatHandler) ConfirmMediaUpload(ctx context.Context, req *connect.Request[chatv1.ConfirmMediaUploadRequest]) (*connect.Response[chatv1.ConfirmMediaUploadResponse], error) {
	response, err := h.service.ConfirmMediaUpload(ctx, req.Msg.GetUploadId(), req.Msg.GetEtag())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(response), nil
}

func (h *ChatHandler) GetUnreadCounts(ctx context.Context, req *connect.Request[chatv1.GetUnreadCountsRequest]) (*connect.Response[chatv1.GetUnreadCountsResponse], error) {
	userID := getUserIDFromRequest(req)
	counts, err := h.service.GetUnreadCounts(ctx, userID)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&chatv1.GetUnreadCountsResponse{
		UnreadCounts: counts,
	}), nil
}

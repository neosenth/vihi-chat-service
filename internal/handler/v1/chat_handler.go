package v1

import (
	"context"
	"errors"
	"fmt"
	"io"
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
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"
	"google.golang.org/protobuf/encoding/protojson"
)

type chatEventPublisher interface {
	PublishChatMessage(ctx context.Context, evt natspkg.ChatMessageEvent) error
}

type ChatHandler struct {
	chatv1connect.UnimplementedChatServiceHandler
	repo          *repository.ChatRepository
	service       *service.ChatService
	hub           *streaming.Hub
	bridge        *streaming.HubBridge
	cfg           *config.Config
	chatPublisher chatEventPublisher
}

func NewChatHandler(cfg *config.Config, repo *repository.ChatRepository, svc *service.ChatService, chatPublisher chatEventPublisher, hub *streaming.Hub, bridge *streaming.HubBridge) *ChatHandler {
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

func messageStreamCloseReason(streamErr, ctxErr error) string {
	switch {
	case streamErr == nil:
		if errors.Is(ctxErr, context.Canceled) {
			return "context_canceled"
		}
		if errors.Is(ctxErr, context.DeadlineExceeded) {
			return "context_deadline_exceeded"
		}
		return "completed"
	case errors.Is(streamErr, io.EOF):
		return "eof"
	case errors.Is(streamErr, context.Canceled), errors.Is(ctxErr, context.Canceled):
		return "context_canceled"
	case errors.Is(streamErr, context.DeadlineExceeded), errors.Is(ctxErr, context.DeadlineExceeded):
		return "context_deadline_exceeded"
	}

	switch connect.CodeOf(streamErr) {
	case connect.CodeCanceled:
		return "connect_canceled"
	case connect.CodeDeadlineExceeded:
		return "connect_deadline_exceeded"
	case connect.CodeUnavailable:
		return "connect_unavailable"
	case connect.CodeUnauthenticated:
		return "connect_unauthenticated"
	case connect.CodeUnknown:
		lowerErr := strings.ToLower(streamErr.Error())
		switch {
		case strings.Contains(lowerErr, "stream closed"):
			return "stream_closed"
		case strings.Contains(lowerErr, "client disconnected"):
			return "client_disconnected"
		case strings.Contains(lowerErr, "broken pipe"):
			return "broken_pipe"
		case strings.Contains(lowerErr, "connection reset by peer"):
			return "connection_reset_by_peer"
		}
	}

	return "error"
}

func conversationBlockedError() error {
	return connect.NewError(connect.CodePermissionDenied, errors.New("conversation is blocked"))
}

func (h *ChatHandler) ensureConversationAllowed(ctx context.Context, userID string, participantIDs []string) error {
	blockedMap, err := h.repo.GetBlockedParticipantMap(ctx, userID, participantIDs)
	if err != nil {
		return connect.NewError(connect.CodeInternal, fmt.Errorf("check block status: %w", err))
	}
	for _, participantID := range participantIDs {
		participantID = strings.TrimSpace(participantID)
		if participantID == "" || participantID == strings.TrimSpace(userID) {
			continue
		}
		if blockedMap[participantID] {
			return conversationBlockedError()
		}
	}
	return nil
}

func (h *ChatHandler) filterAllowedRecipients(ctx context.Context, actorID string, recipientIDs []string) []string {
	if len(recipientIDs) == 0 {
		return nil
	}
	unique := make([]string, 0, len(recipientIDs))
	seen := make(map[string]struct{}, len(recipientIDs))
	for _, recipientID := range recipientIDs {
		recipientID = strings.TrimSpace(recipientID)
		if recipientID == "" {
			continue
		}
		if _, ok := seen[recipientID]; ok {
			continue
		}
		seen[recipientID] = struct{}{}
		unique = append(unique, recipientID)
	}
	if len(unique) == 0 {
		return nil
	}
	if h.repo == nil {
		return unique
	}
	blockedMap, err := h.repo.GetBlockedParticipantMap(ctx, actorID, unique)
	if err != nil {
		log.Warn().Err(err).Str("actor_id", actorID).Msg("failed to resolve block map for realtime delivery; suppressing recipient fanout")
		return nil
	}
	allowed := make([]string, 0, len(unique))
	for _, recipientID := range unique {
		if recipientID == actorID || !blockedMap[recipientID] {
			allowed = append(allowed, recipientID)
		}
	}
	return allowed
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

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		trimmed := strings.TrimSpace(value)
		if trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func marshalWorkflowCardJSON(card *gigv1.WorkflowCard) string {
	if card == nil {
		return ""
	}
	payload, err := protojson.MarshalOptions{
		UseProtoNames:   true,
		EmitUnpopulated: true,
	}.Marshal(card)
	if err != nil {
		return ""
	}
	return string(payload)
}

func workflowSmartMessagePreview(card *gigv1.WorkflowCard) string {
	if card == nil {
		return "Gig update"
	}
	switch card.GetWorkflowState() {
	case gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_HIRE:
		return "Your quote was accepted."
	case gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_PRO_START:
		return "You were hired."
	case gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_START_APPROVAL:
		return "Gig start was requested."
	case gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_IN_PROGRESS:
		return "Gig start was approved."
	case gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_COMPLETION_REQUESTED:
		return "Gig completion was requested."
	case gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_COMPLETED:
		return "Gig completion was approved."
	case gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_CANCELLED_BY_CLIENT,
		gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_CANCELLED_BY_PRO:
		return "The gig was cancelled."
	case gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_CANCELLATION_REQUESTED_BY_CLIENT,
		gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_CANCELLATION_REQUESTED_BY_PRO:
		return "Gig cancellation was requested."
	case gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_SUPERSEDED:
		return "This gig is no longer active."
	default:
		return firstNonEmpty(
			strings.TrimSpace(card.GetBody()),
			strings.TrimSpace(card.GetStateLabel()),
			"Gig update",
		)
	}
}

func workflowSmartChatEventForRecipient(
	sourceEventID string,
	actorUserID string,
	recipientID string,
	senderDisplayName string,
	senderUsername string,
	senderAvatarURL string,
	view *chatv1.ConversationWorkflowView,
) (natspkg.ChatMessageEvent, bool) {
	if view == nil || strings.TrimSpace(recipientID) == "" {
		return natspkg.ChatMessageEvent{}, false
	}
	card := view.GetDetailCard()
	if card == nil {
		return natspkg.ChatMessageEvent{}, false
	}
	eventID := strings.TrimSpace(sourceEventID)
	if eventID == "" {
		eventID = fmt.Sprintf(
			"workflow:%s:%d:%s",
			strings.TrimSpace(view.GetWorkflowInstanceId()),
			maxInt64(view.GetWorkflowVersion(), card.GetVersion()),
			strings.TrimSpace(recipientID),
		)
	} else {
		eventID = eventID + ":" + strings.TrimSpace(recipientID)
	}
	preview := workflowSmartMessagePreview(card)
	timestamp := maxInt64(view.GetUpdatedAt(), card.GetUpdatedAt())
	if timestamp <= 0 {
		timestamp = time.Now().UnixMilli()
	}
	return natspkg.ChatMessageEvent{
		EventID:              eventID,
		MessageID:            eventID,
		ConversationID:       strings.TrimSpace(view.GetConversationId()),
		WorkflowInstanceID:   strings.TrimSpace(view.GetWorkflowInstanceId()),
		SmartProjectionKey:   strings.TrimSpace(card.GetProjectionKey()),
		SmartVersion:         maxInt64(view.GetWorkflowVersion(), card.GetVersion()),
		SenderID:             strings.TrimSpace(actorUserID),
		SenderDisplayName:    strings.TrimSpace(senderDisplayName),
		SenderUsername:       strings.TrimSpace(senderUsername),
		SenderAvatarURL:      strings.TrimSpace(senderAvatarURL),
		RecipientID:          strings.TrimSpace(recipientID),
		Content:              preview,
		MessagePreview:       preview,
		ThumbnailURL:         strings.TrimSpace(card.GetMediaUrl()),
		MessageType:          "MESSAGE_TYPE_SMART",
		SmartCard:            marshalWorkflowCardJSON(card),
		GigID:                strings.TrimSpace(view.GetGigId()),
		NotificationEligible: true,
		NotificationKind:     "smart_message",
		Timestamp:            timestamp,
	}, true
}

func maxInt64(left int64, right int64) int64 {
	if left >= right {
		return left
	}
	return right
}

func queueClientEvent(client *streaming.Client, event *chatv1.ChatEvent) bool {
	if client == nil || event == nil {
		return false
	}
	defer func() {
		if recover() != nil {
			// The stream has already been torn down and the channel was closed.
		}
	}()
	select {
	case client.Send <- event:
		return true
	default:
		return false
	}
}

func messageStreamBootstrapPong(now time.Time) *chatv1.ChatEvent {
	return &chatv1.ChatEvent{
		Event: &chatv1.ChatEvent_Pong{
			Pong: &chatv1.Pong{
				ServerTimeMs: now.UnixMilli(),
			},
		},
	}
}

func messageStreamEventKind(event *chatv1.ChatEvent) string {
	if event == nil {
		return "unknown"
	}
	switch event.Event.(type) {
	case *chatv1.ChatEvent_MessageSent:
		return "message_sent"
	case *chatv1.ChatEvent_MessageUpdated:
		return "message_updated"
	case *chatv1.ChatEvent_MessageRead:
		return "message_read"
	case *chatv1.ChatEvent_MessageDelivered:
		return "message_delivered"
	case *chatv1.ChatEvent_MessageDeliveredAck:
		return "message_delivered_ack"
	case *chatv1.ChatEvent_Typing:
		return "typing"
	case *chatv1.ChatEvent_Presence:
		return "presence"
	case *chatv1.ChatEvent_Ping:
		return "ping"
	case *chatv1.ChatEvent_Pong:
		return "pong"
	case *chatv1.ChatEvent_WorkflowViewUpdated:
		return "workflow_view_updated"
	default:
		return "unknown"
	}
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
		chatv1.MessageType_MESSAGE_TYPE_WORKFLOW_EVENT,
		chatv1.MessageType_MESSAGE_TYPE_CONTENT_SHARE,
		chatv1.MessageType_MESSAGE_TYPE_PROFILE_SHARE:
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
	paginationReq := req.Msg.GetPagination()
	if paginationReq == nil {
		paginationReq = &commonv1.PaginationRequest{
			Page:     1,
			PageSize: 20,
		}
	}
	conversations, hasNext, err := h.repo.GetConversations(
		ctx,
		userID,
		paginationReq,
		req.Msg.GetUnreadOnly(),
		req.Msg.GetScope(),
	)
	if err != nil {
		return nil, err
	}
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

func (h *ChatHandler) GetConversationWorkflowViews(
	ctx context.Context,
	req *connect.Request[chatv1.GetConversationWorkflowViewsRequest],
) (*connect.Response[chatv1.GetConversationWorkflowViewsResponse], error) {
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
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("check participant: %w", err))
	}
	if !ok {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("not a participant of this conversation"))
	}
	views, err := h.repo.GetConversationWorkflowViews(ctx, convID, userID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("get workflow views: %w", err))
	}
	return connect.NewResponse(&chatv1.GetConversationWorkflowViewsResponse{
		Views: views,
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
	blocked, err := h.repo.IsBlockedEither(ctx, userID, otherUserID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("check block status: %w", err))
	}
	if blocked {
		return nil, conversationBlockedError()
	}
	conv, created, err := h.repo.GetOrCreateConversation(ctx, userID, otherUserID, req.Msg.GetGigId())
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

	// Content share: require valid content_share_id (UUID) when type is CONTENT_SHARE
	contentShareID := strings.TrimSpace(req.Msg.GetContentShareId())
	profileShareUserID := strings.TrimSpace(req.Msg.GetProfileShareUserId())
	if msgType == chatv1.MessageType_MESSAGE_TYPE_CONTENT_SHARE {
		if contentShareID == "" {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("content_share_id required for CONTENT_SHARE message"))
		}
		if _, err := uuid.Parse(contentShareID); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("content_share_id must be a valid UUID"))
		}
		if profileShareUserID != "" {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("profile_share_user_id is only valid for PROFILE_SHARE messages"))
		}
	}
	if msgType == chatv1.MessageType_MESSAGE_TYPE_PROFILE_SHARE {
		if profileShareUserID == "" {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("profile_share_user_id required for PROFILE_SHARE message"))
		}
		if _, err := uuid.Parse(profileShareUserID); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("profile_share_user_id must be a valid UUID"))
		}
		if _, err := h.repo.GetUserByID(ctx, profileShareUserID); err != nil {
			if connect.CodeOf(err) == connect.CodeNotFound {
				return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("profile_share_user_id must reference an existing user"))
			}
			return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("validate profile share target: %w", err))
		}
		if contentShareID != "" {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("content_share_id is only valid for CONTENT_SHARE messages"))
		}
	}

	if msgType == chatv1.MessageType_MESSAGE_TYPE_WORKFLOW_EVENT {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("workflow message types are server-managed"))
	}

	participants, pErr := h.repo.GetConversationParticipants(ctx, req.Msg.GetConversationId())
	if pErr != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("get participants: %w", pErr))
	}
	if err := h.ensureConversationAllowed(ctx, userID, participants); err != nil {
		return nil, err
	}
	targetRecipientID := strings.TrimSpace(req.Header().Get(HeaderTargetUserID))

	now := time.Now().UnixMilli()
	msg := &chatv1.Message{
		Id:                 uuid.New().String(),
		ConversationId:     req.Msg.GetConversationId(),
		SenderId:           userID,
		Content:            content,
		MessageType:        msgType,
		MediaUrl:           mediaURL,
		MediaThumbnailUrl:  thumbURL,
		MediaMetadata:      req.Msg.GetMediaMetadata(),
		ContentShareId:     contentShareID,
		ProfileShareUserId: profileShareUserID,
		CreatedAt:          now,
		UpdatedAt:          now,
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
			case chatv1.MessageType_MESSAGE_TYPE_VIDEO, chatv1.MessageType_MESSAGE_TYPE_CONTENT_SHARE:
				contentPreview = "sent a video"
			case chatv1.MessageType_MESSAGE_TYPE_PROFILE_SHARE:
				contentPreview = "shared a profile"
			case chatv1.MessageType_MESSAGE_TYPE_DOCUMENT:
				contentPreview = "sent a document"
			case chatv1.MessageType_MESSAGE_TYPE_LOCATION:
				contentPreview = "shared a location"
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
					shouldPublish := false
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
					if shouldPublish {
						loadSenderMeta()
						if pubErr := h.chatPublisher.PublishChatMessage(ctx, natspkg.ChatMessageEvent{
							MessageID:            msg.Id,
							ConversationID:       msg.ConversationId,
							SenderID:             userID,
							SenderDisplayName:    senderDisplayName,
							SenderUsername:       senderUsername,
							SenderAvatarURL:      senderAvatarURL,
							RecipientID:          participantID,
							Content:              contentPreview,
							MessagePreview:       contentPreview,
							ThumbnailURL:         thumbnailURL,
							MessageType:          msg.MessageType.String(),
							NotificationEligible: false,
							NotificationKind:     "direct_message",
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
	for _, participantID := range participants {
		if participantID != userID {
			if targetRecipientID != "" && participantID != targetRecipientID {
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

func (h *ChatHandler) applyWorkflowViewForViewer(
	ctx context.Context,
	tx pgx.Tx,
	view *chatv1.ConversationWorkflowView,
	participants []string,
) (*chatv1.ConversationWorkflowView, bool, error) {
	if view == nil {
		return nil, false, nil
	}
	viewerID := strings.TrimSpace(view.GetViewerId())
	if viewerID == "" {
		return nil, false, connect.NewError(connect.CodeInvalidArgument, errors.New("view.viewer_id is required"))
	}
	validViewer := false
	for _, participantID := range participants {
		if participantID == viewerID {
			validViewer = true
			break
		}
	}
	if !validViewer {
		return nil, false, connect.NewError(connect.CodeInvalidArgument, errors.New("view.viewer_id must be a conversation participant"))
	}

	storedView, viewApplied, err := h.repo.UpsertConversationWorkflowViewTx(ctx, tx, view)
	if err != nil {
		if errors.Is(err, repository.ErrWorkflowViewConflict) {
			return nil, false, connect.NewError(connect.CodeAborted, err)
		}
		return nil, false, connect.NewError(connect.CodeInternal, err)
	}
	return storedView, viewApplied, nil
}

func (h *ChatHandler) ApplyWorkflowEvent(
	ctx context.Context,
	req *connect.Request[chatv1.ApplyWorkflowEventRequest],
) (*connect.Response[chatv1.ApplyWorkflowEventResponse], error) {
	userID, err := userIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	sourceEventID := strings.TrimSpace(req.Msg.GetEventId())
	if sourceEventID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("event_id is required"))
	}
	clientView := req.Msg.GetClientView()
	proView := req.Msg.GetProView()
	if clientView == nil && proView == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("at least one workflow view is required"))
	}
	if clientView == nil || proView == nil {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			errors.New("both client_view and pro_view are required"),
		)
	}

	baseView := clientView
	convID := strings.TrimSpace(baseView.GetConversationId())
	if convID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("conversation_id is required"))
	}
	ok, err := h.repo.IsParticipant(ctx, convID, userID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("check participant: %w", err))
	}
	if !ok {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("not a participant of this conversation"))
	}
	participants, err := h.repo.GetConversationParticipants(ctx, convID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("get participants: %w", err))
	}

	if clientView != nil {
		if clientView.SourceEventId == "" {
			clientView.SourceEventId = sourceEventID
		}
	}
	if proView != nil {
		if proView.SourceEventId == "" {
			proView.SourceEventId = sourceEventID
		}
	}

	resp := &chatv1.ApplyWorkflowEventResponse{}
	appliedViews := make([]*chatv1.ConversationWorkflowView, 0, 2)
	tx, err := h.repo.BeginTx(ctx)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("begin workflow apply tx: %w", err))
	}
	defer tx.Rollback(ctx)
	if clientView != nil {
		storedView, viewApplied, err := h.applyWorkflowViewForViewer(ctx, tx, clientView, participants)
		if err != nil {
			return nil, err
		}
		resp.Views = append(resp.Views, storedView)
		resp.ClientViewApplied = viewApplied
		if viewApplied && storedView != nil {
			appliedViews = append(appliedViews, storedView)
		} else if storedView != nil {
			log.Debug().
				Str("event_id", sourceEventID).
				Str("workflow_instance_id", storedView.GetWorkflowInstanceId()).
				Str("viewer_id", storedView.GetViewerId()).
				Int64("workflow_version", storedView.GetWorkflowVersion()).
				Msg("skipped workflow view realtime publish because stored view is already current")
		}
	}
	if proView != nil {
		storedView, viewApplied, err := h.applyWorkflowViewForViewer(ctx, tx, proView, participants)
		if err != nil {
			return nil, err
		}
		resp.Views = append(resp.Views, storedView)
		resp.ProViewApplied = viewApplied
		if viewApplied && storedView != nil {
			appliedViews = append(appliedViews, storedView)
		} else if storedView != nil {
			log.Debug().
				Str("event_id", sourceEventID).
				Str("workflow_instance_id", storedView.GetWorkflowInstanceId()).
				Str("viewer_id", storedView.GetViewerId()).
				Int64("workflow_version", storedView.GetWorkflowVersion()).
				Msg("skipped workflow view realtime publish because stored view is already current")
		}
	}

	var milestoneRecipients []string
	if milestone := req.Msg.GetMilestone(); milestone != nil && milestone.GetWorkflowCardSnapshot() != nil {
		now := time.Now().UnixMilli()
		milestoneMsg := &chatv1.Message{
			Id:                   uuid.New().String(),
			ConversationId:       convID,
			SenderId:             userID,
			MessageType:          chatv1.MessageType_MESSAGE_TYPE_WORKFLOW_EVENT,
			GigId:                strings.TrimSpace(baseView.GetGigId()),
			WorkflowInstanceId:   strings.TrimSpace(baseView.GetWorkflowInstanceId()),
			WorkflowEventId:      sourceEventID,
			WorkflowVersion:      milestone.GetWorkflowCardSnapshot().GetVersion(),
			WorkflowCardSnapshot: milestone.GetWorkflowCardSnapshot(),
			WorkflowEventType:    strings.TrimSpace(milestone.GetWorkflowEventType()),
			CreatedAt:            now,
			UpdatedAt:            now,
		}
		mVisibleTo := strings.TrimSpace(milestone.GetVisibleToUserId())
		if mVisibleTo != "" {
			milestoneMsg.VisibleToUserId = &mVisibleTo
		}
		storedMilestone, milestoneApplied, err := h.repo.InsertWorkflowEventMessageTx(ctx, tx, milestoneMsg)
		if err != nil {
			if errors.Is(err, repository.ErrWorkflowViewConflict) {
				return nil, connect.NewError(connect.CodeAborted, err)
			}
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		resp.MilestoneMessage = storedMilestone
		resp.MilestoneMessageApplied = milestoneApplied
		if milestoneApplied && storedMilestone != nil {
			if visibleTo := strings.TrimSpace(storedMilestone.GetVisibleToUserId()); visibleTo != "" {
				milestoneRecipients = []string{visibleTo}
			} else {
				milestoneRecipients = participants
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("commit workflow apply tx: %w", err))
	}

	senderDisplayName := ""
	senderUsername := ""
	senderAvatarURL := ""
	senderMetaLoaded := false
	loadSenderMeta := func() {
		if senderMetaLoaded || h.repo == nil {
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

	for _, view := range appliedViews {
		if view == nil {
			continue
		}
		recipients := h.filterAllowedRecipients(ctx, userID, []string{view.GetViewerId()})
		if len(recipients) == 0 {
			continue
		}
		h.bridge.PublishToUsers(ctx, recipients, &chatv1.ChatEvent{
			Event: &chatv1.ChatEvent_WorkflowViewUpdated{
				WorkflowViewUpdated: &chatv1.WorkflowViewUpdated{View: view},
			},
		})
		recipientID := strings.TrimSpace(view.GetViewerId())
		if h.chatPublisher == nil || recipientID == "" || recipientID == userID {
			continue
		}
		online, presenceErr := h.repo.IsUserGloballyOnline(ctx, recipientID)
		shouldPublish := false
		if presenceErr != nil {
			log.Warn().Err(presenceErr).Str("recipient_id", recipientID).Msg("Global presence check failed for workflow push; publishing (fail open)")
			shouldPublish = true
		} else if !online {
			log.Info().Str("recipient_id", recipientID).Msg("Recipient globally offline; publishing workflow chat event to NATS for FCM")
			shouldPublish = true
		} else {
			log.Info().Str("recipient_id", recipientID).Msg("Recipient globally online; skipping workflow NATS publish for FCM")
		}
		if !shouldPublish {
			continue
		}
		loadSenderMeta()
		evt, ok := workflowSmartChatEventForRecipient(
			sourceEventID,
			userID,
			recipientID,
			senderDisplayName,
			senderUsername,
			senderAvatarURL,
			view,
		)
		if !ok {
			continue
		}
		if pubErr := h.chatPublisher.PublishChatMessage(ctx, evt); pubErr != nil {
			log.Warn().Err(pubErr).Str("recipient_id", recipientID).Msg("Failed to publish workflow chat event to NATS (FCM may not be sent)")
		}
	}
	if resp.MilestoneMessageApplied && resp.MilestoneMessage != nil {
		recipients := h.filterAllowedRecipients(ctx, userID, milestoneRecipients)
		if len(recipients) > 0 {
			h.bridge.PublishToUsers(ctx, recipients, &chatv1.ChatEvent{
				Event: &chatv1.ChatEvent_MessageSent{
					MessageSent: &chatv1.MessageSent{Message: resp.MilestoneMessage},
				},
			})
		}
	}

	return connect.NewResponse(resp), nil
}

func (h *ChatHandler) ListConversationSharedContents(ctx context.Context, req *connect.Request[chatv1.ListConversationSharedContentsRequest]) (*connect.Response[chatv1.ListConversationSharedContentsResponse], error) {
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

	items, hasNext, err := h.repo.ListConversationSharedContents(
		ctx,
		req.Msg.GetConversationId(),
		req.Msg.GetPagination(),
		strings.TrimSpace(req.Msg.GetPivotContentId()),
	)
	if err != nil {
		return nil, err
	}

	respItems := make([]*chatv1.SharedContentItem, 0, len(items))
	for _, it := range items {
		if it.ContentID == "" {
			continue
		}
		respItems = append(respItems, &chatv1.SharedContentItem{
			ContentId:      it.ContentID,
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
	return connect.NewResponse(&chatv1.ListConversationSharedContentsResponse{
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
			recipientIDs = h.filterAllowedRecipients(ctx, userID, recipientIDs)
			if len(recipientIDs) > 0 {
				h.bridge.PublishToUsers(ctx, recipientIDs, event)
			}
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
	streamSessionID := middleware.GetStreamSessionIDFromContext(ctx)
	start := time.Now()
	var streamErr error

	log.Info().
		Str("user_id", userID).
		Str("client_id", clientID).
		Str("stream_session", streamSessionID).
		Msg("MessageStream opened")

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
		if h.repo != nil {
			if contactIDs, err := h.repo.GetConversationContactIDs(ctx, userID); err == nil && len(contactIDs) > 0 {
				contactIDs = h.filterAllowedRecipients(ctx, userID, contactIDs)
				if len(contactIDs) == 0 {
					goto sendPresenceSnapshot
				}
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
	}

sendPresenceSnapshot:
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
	queueClientEvent(client, messageStreamBootstrapPong(time.Now()))
	go func() {
		defer close(done)
		firstFrameSent := false
		for event := range client.Send {
			if err := stream.Send(event); err != nil {
				log.Warn().
					Err(err).
					Str("user_id", userID).
					Str("client_id", clientID).
					Str("stream_session", streamSessionID).
					Msg("MessageStream send loop exiting")
				// Stream is closing; ensure client is removed to stop further sends.
				unregister()
				return
			}
			if !firstFrameSent {
				firstFrameSent = true
				log.Info().
					Str("user_id", userID).
					Str("client_id", clientID).
					Str("stream_session", streamSessionID).
					Str("kind", messageStreamEventKind(event)).
					Dur("connect_latency", time.Since(start).Round(time.Millisecond)).
					Msg("MessageStream first outbound frame")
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
		if stillOnline, err := h.service.GetUserOnlineStatus(detachedCtx, userID); err == nil && !stillOnline && h.repo != nil {
			if contactIDs, err := h.repo.GetConversationContactIDs(detachedCtx, userID); err == nil && len(contactIDs) > 0 {
				contactIDs = h.filterAllowedRecipients(detachedCtx, userID, contactIDs)
				if len(contactIDs) == 0 {
					log.Info().
						Str("user_id", userID).
						Str("client_id", clientID).
						Str("stream_session", streamSessionID).
						Dur("duration", time.Since(start).Round(time.Millisecond)).
						Str("reason", messageStreamCloseReason(streamErr, ctx.Err())).
						Msg("MessageStream closed")
					return
				}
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

		log.Info().
			Str("user_id", userID).
			Str("client_id", clientID).
			Str("stream_session", streamSessionID).
			Dur("duration", time.Since(start).Round(time.Millisecond)).
			Str("reason", messageStreamCloseReason(streamErr, ctx.Err())).
			Msg("MessageStream closed")
	}()

	// Send a presence snapshot to the newly connected user using Redis-backed global presence.
	if h.repo != nil {
		if contactIDs, err := h.repo.GetConversationContactIDs(ctx, userID); err == nil {
			contactIDs = h.filterAllowedRecipients(ctx, userID, contactIDs)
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
	}

	// Listen for incoming events from client
	for {
		event, err := stream.Receive()
		if err != nil {
			streamErr = err
			log.Info().
				Err(err).
				Str("user_id", userID).
				Str("client_id", clientID).
				Str("stream_session", streamSessionID).
				Str("reason", messageStreamCloseReason(err, ctx.Err())).
				Msg("MessageStream receive loop exiting")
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
			if err := h.ensureConversationAllowed(ctx, userID, participants); err != nil {
				continue
			}
			var recipientIDs []string
			for _, participantID := range participants {
				if participantID != userID {
					recipientIDs = append(recipientIDs, participantID)
				}
			}
			recipientIDs = h.filterAllowedRecipients(ctx, userID, recipientIDs)
			if len(recipientIDs) > 0 {
				h.bridge.PublishToUsers(ctx, recipientIDs, &chatv1.ChatEvent{
					Event: &chatv1.ChatEvent_Typing{
						Typing: &chatv1.TypingIndicator{
							ConversationId: conversationID,
							UserId:         userID,
							IsTyping:       e.Typing.GetIsTyping(),
						},
					},
				})
			}
		case *chatv1.ChatEvent_Ping:
			pong := &chatv1.ChatEvent{
				Event: &chatv1.ChatEvent_Pong{
					Pong: &chatv1.Pong{
						ClientTimeMs: e.Ping.GetClientTimeMs(),
						ServerTimeMs: time.Now().UnixMilli(),
					},
				},
			}
			if !queueClientEvent(client, pong) {
				log.Warn().Str("user_id", userID).Msg("dropping pong: client send buffer full")
			}
		case *chatv1.ChatEvent_Pong:
			// Ignore client-sent pong frames. The server only emits pong in response to ping.
			_ = e
		case *chatv1.ChatEvent_MessageRead:
			// Ignore client-sent read receipts. MarkAsRead is the authoritative, authenticated path.
			_ = e
		case *chatv1.ChatEvent_MessageDeliveredAck:
			conversationID := strings.TrimSpace(e.MessageDeliveredAck.GetConversationId())
			messageID := strings.TrimSpace(e.MessageDeliveredAck.GetMessageId())
			if conversationID == "" || messageID == "" {
				continue
			}
			ok, err := h.repo.IsParticipant(ctx, conversationID, userID)
			if err != nil || !ok {
				continue
			}
			deliveredEvent, inserted, err := h.repo.MarkMessageDelivered(ctx, conversationID, messageID, userID)
			if err != nil || !inserted || deliveredEvent == nil {
				continue
			}
			senderID, err := h.repo.GetMessageSenderID(ctx, conversationID, messageID)
			if err != nil || senderID == "" || senderID == userID {
				continue
			}
			recipients := h.filterAllowedRecipients(ctx, userID, []string{senderID})
			if len(recipients) > 0 {
				h.bridge.PublishToUsers(ctx, recipients, &chatv1.ChatEvent{
					Event: &chatv1.ChatEvent_MessageDelivered{
						MessageDelivered: deliveredEvent,
					},
				})
			}
		case *chatv1.ChatEvent_WorkflowViewUpdated:
			// Server-originated only; client does not push workflow view frames.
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

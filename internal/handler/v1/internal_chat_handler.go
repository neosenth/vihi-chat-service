package v1

import (
	"context"
	"errors"
	"strings"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"git.xsenth.com/neosenth/vihi-chat-service/internal/middleware"
	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/chat/v1/chatv1connect"
)

// Procedure paths for internal RPCs (used by config.InternalEndpoints and auth).
const (
	InternalGetOrCreateConversationProcedure   = "/chat.v1.InternalChatService/GetOrCreateConversationInternal"
	InternalSendMessageProcedure               = "/chat.v1.InternalChatService/SendMessageInternal"
	InternalUpdateSmartMessagePayloadProcedure = "/chat.v1.InternalChatService/UpdateSmartMessagePayloadInternal"
	InternalUpsertSmartCardProcedure           = "/chat.v1.InternalChatService/UpsertSmartCardInternal"

	HeaderActingUserID = "X-Acting-User-ID"
	HeaderTargetUserID = "X-Target-User-ID"

	allowedSmartPayloadCallerService = "job-service"
)

var _ chatv1connect.InternalChatServiceHandler = (*InternalChatHandler)(nil)

// InternalChatHandler contains service-to-service-only RPC handlers.
// It mirrors the dedicated internal handler split used by other services.
type InternalChatHandler struct {
	chatHandler *ChatHandler
}

func NewInternalChatHandler(chatHandler *ChatHandler) *InternalChatHandler {
	return &InternalChatHandler{chatHandler: chatHandler}
}

func (h *InternalChatHandler) GetOrCreateConversationInternal(
	ctx context.Context,
	req *connect.Request[chatv1.GetOrCreateConversationRequest],
) (*connect.Response[chatv1.GetOrCreateConversationResponse], error) {
	actingUserID := strings.TrimSpace(req.Header().Get(HeaderActingUserID))
	if actingUserID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("X-Acting-User-ID is required"))
	}
	if _, err := uuid.Parse(actingUserID); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("X-Acting-User-ID must be a valid UUID"))
	}

	ctx = context.WithValue(ctx, middleware.UserIDContextKey{}, actingUserID)
	return h.chatHandler.GetOrCreateConversation(ctx, req)
}

func (h *InternalChatHandler) SendMessageInternal(
	ctx context.Context,
	req *connect.Request[chatv1.SendMessageRequest],
) (*connect.Response[chatv1.SendMessageResponse], error) {
	actingUserID := strings.TrimSpace(req.Header().Get(HeaderActingUserID))
	if actingUserID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("X-Acting-User-ID is required"))
	}
	if _, err := uuid.Parse(actingUserID); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("X-Acting-User-ID must be a valid UUID"))
	}
	targetUserID := strings.TrimSpace(req.Header().Get(HeaderTargetUserID))
	if targetUserID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("X-Target-User-ID is required"))
	}
	if _, err := uuid.Parse(targetUserID); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("X-Target-User-ID must be a valid UUID"))
	}
	if targetUserID == actingUserID {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("X-Target-User-ID must be different from actor"))
	}

	ctx = context.WithValue(ctx, middleware.UserIDContextKey{}, actingUserID)
	return h.chatHandler.SendMessage(ctx, req)
}

func (h *InternalChatHandler) UpdateSmartMessagePayloadInternal(
	ctx context.Context,
	req *connect.Request[chatv1.UpdateSmartMessagePayloadRequest],
) (*connect.Response[chatv1.UpdateSmartMessagePayloadResponse], error) {
	caller := strings.TrimSpace(req.Header().Get(middleware.HeaderServiceName))
	if caller != allowedSmartPayloadCallerService {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("only job-service may update smart message payloads"))
	}
	return h.chatHandler.UpdateSmartMessagePayload(ctx, req)
}

func (h *InternalChatHandler) UpsertSmartCardInternal(
	ctx context.Context,
	req *connect.Request[chatv1.UpsertSmartCardRequest],
) (*connect.Response[chatv1.UpsertSmartCardResponse], error) {
	caller := strings.TrimSpace(req.Header().Get(middleware.HeaderServiceName))
	if caller != allowedSmartPayloadCallerService {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("only job-service may upsert smart cards"))
	}
	actingUserID := strings.TrimSpace(req.Header().Get(HeaderActingUserID))
	if actingUserID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("X-Acting-User-ID is required"))
	}
	if _, err := uuid.Parse(actingUserID); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("X-Acting-User-ID must be a valid UUID"))
	}
	targetUserID := strings.TrimSpace(req.Header().Get(HeaderTargetUserID))
	if targetUserID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("X-Target-User-ID is required"))
	}
	if _, err := uuid.Parse(targetUserID); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("X-Target-User-ID must be a valid UUID"))
	}

	ctx = context.WithValue(ctx, middleware.UserIDContextKey{}, actingUserID)
	return h.chatHandler.UpsertSmartCard(ctx, req)
}

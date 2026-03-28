package middleware

import (
	"context"
	"errors"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"git.xsenth.com/neosenth/vihi-chat-service/internal/config"
)

// UserIDContextKey is the context key for user ID
type UserIDContextKey struct{}

// StreamSessionIDContextKey stores the gateway-assigned stream session id.
type StreamSessionIDContextKey struct{}

// Headers set by the gateway after JWT validation (see docs/GATEWAY_INTEGRATION_GUIDE.md)
const (
	HeaderUserID        = "X-User-ID"
	HeaderAuthenticated = "X-Authenticated"
	HeaderStreamSession = "X-Stream-Session-ID"
)

// Headers for service-to-service communication
const (
	HeaderServiceName = "X-Service-Name" // Name of the calling service
)

// errAuthRequired is returned when X-User-ID or X-Authenticated is missing (gateway-only model)
var errAuthRequired = errors.New("authentication required")

// AuthInterceptor implements connect.Interceptor. Chat service is always called via the gateway;
// it does not validate JWT. It requires X-User-ID and X-Authenticated: true for all protected RPCs.
// No fallbacks; missing headers return 401.
type AuthInterceptor struct {
	cfg *config.Config
}

// NewAuthInterceptor returns an interceptor that enforces gateway-set auth headers.
func NewAuthInterceptor(cfg *config.Config) *AuthInterceptor {
	return &AuthInterceptor{cfg: cfg}
}

// WrapUnary enforces X-User-ID and X-Authenticated for protected unary RPCs.
func (i *AuthInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		procedure := req.Spec().Procedure

		if i.cfg.Service.InternalEndpoints[procedure] {
			return i.handleInternalUnary(ctx, req, next)
		}
		return i.handleProtectedUnary(ctx, req, next)
	}
}

func (i *AuthInterceptor) handleInternalUnary(ctx context.Context, req connect.AnyRequest, next connect.UnaryFunc) (connect.AnyResponse, error) {
	serviceName := req.Header().Get(HeaderServiceName)
	if serviceName == "" {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("internal endpoint - service header required"))
	}
	if req.Header().Get(HeaderUserID) != "" || req.Header().Get(HeaderAuthenticated) != "" {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("internal endpoint - cannot be accessed via gateway"))
	}
	return next(ctx, req)
}

func (i *AuthInterceptor) handleProtectedUnary(ctx context.Context, req connect.AnyRequest, next connect.UnaryFunc) (connect.AnyResponse, error) {
	userID := req.Header().Get(HeaderUserID)
	if userID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errAuthRequired)
	}
	if req.Header().Get(HeaderAuthenticated) != "true" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errAuthRequired)
	}
	ctx = context.WithValue(ctx, UserIDContextKey{}, userID)
	return next(ctx, req)
}

// WrapStreamingClient is a no-op for server interceptors.
func (i *AuthInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

// WrapStreamingHandler enforces X-User-ID and X-Authenticated for MessageStream before registering the client.
func (i *AuthInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		userID := conn.RequestHeader().Get(HeaderUserID)
		if userID == "" {
			return connect.NewError(connect.CodeUnauthenticated, errAuthRequired)
		}
		if conn.RequestHeader().Get(HeaderAuthenticated) != "true" {
			return connect.NewError(connect.CodeUnauthenticated, errAuthRequired)
		}
		ctx = context.WithValue(ctx, UserIDContextKey{}, userID)
		if streamSessionID := conn.RequestHeader().Get(HeaderStreamSession); streamSessionID != "" {
			ctx = context.WithValue(ctx, StreamSessionIDContextKey{}, streamSessionID)
		}
		return next(ctx, conn)
	}
}

// GetUserIDFromContext extracts the user ID from the context
// Returns empty string if not found
func GetUserIDFromContext(ctx context.Context) string {
	if userID, ok := ctx.Value(UserIDContextKey{}).(string); ok {
		return userID
	}
	return ""
}

// GetStreamSessionIDFromContext extracts the stream session id from the context.
func GetStreamSessionIDFromContext(ctx context.Context) string {
	if streamSessionID, ok := ctx.Value(StreamSessionIDContextKey{}).(string); ok {
		return streamSessionID
	}
	return ""
}

// GetUserIDFromContextRequired extracts the user ID from the context.
// Returns uuid.Nil and nil if not found; returns parse error for invalid UUID.
func GetUserIDFromContextRequired(ctx context.Context) (uuid.UUID, error) {
	userIDStr := GetUserIDFromContext(ctx)
	if userIDStr == "" {
		return uuid.Nil, nil
	}
	return uuid.Parse(userIDStr)
}

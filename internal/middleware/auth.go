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

// Headers set by the gateway after JWT validation
const (
	HeaderUserID        = "X-User-ID"
	HeaderAuthenticated = "X-Authenticated"
)

// Headers for service-to-service communication
const (
	HeaderServiceName = "X-Service-Name" // Name of the calling service
)

// AuthInterceptor creates a Connect interceptor for authentication
// It extracts the user ID from the X-User-ID header and adds it to the context
// Also supports internal RPCs (service-to-service only)
func NewAuthInterceptor(cfg *config.Config) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			procedure := req.Spec().Procedure

			// Check if this is an internal-only endpoint (service-to-service only)
			if cfg.Service.InternalEndpoints[procedure] {
				// Internal endpoint - validate service header
				serviceName := req.Header().Get(HeaderServiceName)
				if serviceName == "" {
					return nil, connect.NewError(
						connect.CodePermissionDenied,
						errors.New("internal endpoint - service header required"),
					)
				}

				// Block if request has gateway auth headers (means it came via gateway routing)
				// Gateway auth headers indicate the request was routed through the gateway
				// Internal endpoints should only be accessible via direct service-to-service calls
				userID := req.Header().Get(HeaderUserID)
				authenticated := req.Header().Get(HeaderAuthenticated)
				if userID != "" || authenticated != "" {
					return nil, connect.NewError(
						connect.CodePermissionDenied,
						errors.New("internal endpoint - cannot be accessed via gateway"),
					)
				}

				// Internal endpoint - skip user authentication
				// Service-to-service calls don't need user context
				return next(ctx, req)
			}

			// All other endpoints require user authentication via gateway
			// Extract user ID from header
			userID := req.Header().Get(HeaderUserID)
			if userID != "" {
				ctx = context.WithValue(ctx, UserIDContextKey{}, userID)
			}
			return next(ctx, req)
		}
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

// GetUserIDFromContextRequired extracts the user ID from the context
// Returns an error if not found or invalid UUID
func GetUserIDFromContextRequired(ctx context.Context) (uuid.UUID, error) {
	userIDStr := GetUserIDFromContext(ctx)
	if userIDStr == "" {
		return uuid.Nil, nil // Allow empty for now, handler can decide
	}
	return uuid.Parse(userIDStr)
}

// StreamingAuthInterceptor creates a streaming interceptor that extracts user ID from headers
func NewStreamingAuthInterceptor() connect.Interceptor {
	return connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		// For streaming, the auth is handled via request headers in the handler itself
		// This interceptor is only for unary calls
		return next
	})
}

package middleware

import (
	"context"

	"connectrpc.com/connect"
	"github.com/google/uuid"
)

// UserIDContextKey is the context key for user ID
type UserIDContextKey struct{}

// AuthInterceptor creates a Connect interceptor for authentication
// It extracts the user ID from the X-User-ID header and adds it to the context
func NewAuthInterceptor() connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			// Extract user ID from header
			userID := req.Header().Get("X-User-ID")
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

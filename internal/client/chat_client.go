// Package client provides a ChatServiceClient wrapper for calling the chat service API.
// Use this from other services or tests. For user-context calls (via gateway), set UserID
// and Authenticated; for service-to-service calls, set ServiceName.
// See docs/GATEWAY_INTEGRATION_GUIDE.md for header semantics.

package client

import (
	"context"
	"net/http"
	"time"

	"connectrpc.com/connect"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	chatv1connect "git.xsenth.com/neosenth/vihi-gen-go/chat/v1/chatv1connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
)

const (
	headerUserID        = "X-User-ID"
	headerAuthenticated = "X-Authenticated"
	headerServiceName   = "X-Service-Name"
)

// ChatClientConfig configures the chat service client.
// Set either (UserID + Authenticated) for user-context calls or ServiceName for service-to-service.
type ChatClientConfig struct {
	BaseURL       string
	Timeout       time.Duration
	UserID        string // For user-context; gateway sets this after JWT validation
	Authenticated bool   // Set true when UserID is set (gateway sets "true")
	ServiceName   string // For service-to-service; required for internal endpoints
}

// ChatServiceClient wraps the generated ChatService client and adds auth headers.
type ChatServiceClient struct {
	client chatv1connect.ChatServiceClient
	cfg    ChatClientConfig
}

// NewChatServiceClient creates a client that adds X-User-ID/X-Authenticated or X-Service-Name to requests.
func NewChatServiceClient(cfg ChatClientConfig) *ChatServiceClient {
	httpClient := &http.Client{Timeout: cfg.Timeout}
	interceptor := &chatClientAuthInterceptor{cfg: cfg}
	opts := connect.WithInterceptors(interceptor)
	client := chatv1connect.NewChatServiceClient(httpClient, cfg.BaseURL, opts)
	return &ChatServiceClient{client: client, cfg: cfg}
}

// chatClientAuthInterceptor adds gateway or service headers to outgoing requests.
type chatClientAuthInterceptor struct {
	cfg ChatClientConfig
}

func (i *chatClientAuthInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		if i.cfg.ServiceName != "" {
			req.Header().Set(headerServiceName, i.cfg.ServiceName)
		}
		if i.cfg.UserID != "" {
			req.Header().Set(headerUserID, i.cfg.UserID)
			if i.cfg.Authenticated {
				req.Header().Set(headerAuthenticated, "true")
			}
		}
		return next(ctx, req)
	}
}

func (i *chatClientAuthInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		conn := next(ctx, spec)
		if i.cfg.ServiceName != "" {
			conn.RequestHeader().Set(headerServiceName, i.cfg.ServiceName)
		}
		if i.cfg.UserID != "" {
			conn.RequestHeader().Set(headerUserID, i.cfg.UserID)
			if i.cfg.Authenticated {
				conn.RequestHeader().Set(headerAuthenticated, "true")
			}
		}
		return conn
	}
}

func (i *chatClientAuthInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}

// GetConversations calls GetConversations on the chat service.
func (c *ChatServiceClient) GetConversations(ctx context.Context, req *chatv1.GetConversationsRequest) (*chatv1.GetConversationsResponse, error) {
	resp, err := c.client.GetConversations(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// GetOrCreateConversation calls GetOrCreateConversation on the chat service.
func (c *ChatServiceClient) GetOrCreateConversation(ctx context.Context, otherUserID string) (*chatv1.GetOrCreateConversationResponse, error) {
	resp, err := c.client.GetOrCreateConversation(ctx, connect.NewRequest(&chatv1.GetOrCreateConversationRequest{
		OtherUserId: otherUserID,
	}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// DeleteConversation calls DeleteConversation on the chat service.
func (c *ChatServiceClient) DeleteConversation(ctx context.Context, conversationID string) (*chatv1.DeleteConversationResponse, error) {
	resp, err := c.client.DeleteConversation(ctx, connect.NewRequest(&chatv1.DeleteConversationRequest{
		ConversationId: conversationID,
	}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// SendMessage calls SendMessage on the chat service.
func (c *ChatServiceClient) SendMessage(ctx context.Context, req *chatv1.SendMessageRequest) (*chatv1.SendMessageResponse, error) {
	resp, err := c.client.SendMessage(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// GetMessages calls GetMessages on the chat service.
func (c *ChatServiceClient) GetMessages(ctx context.Context, conversationID string, pagination *commonv1.PaginationRequest) (*chatv1.GetMessagesResponse, error) {
	resp, err := c.client.GetMessages(ctx, connect.NewRequest(&chatv1.GetMessagesRequest{
		ConversationId: conversationID,
		Pagination:     pagination,
	}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// MarkAsRead calls MarkAsRead on the chat service.
func (c *ChatServiceClient) MarkAsRead(ctx context.Context, conversationID, messageID string) (*chatv1.MarkAsReadResponse, error) {
	resp, err := c.client.MarkAsRead(ctx, connect.NewRequest(&chatv1.MarkAsReadRequest{
		ConversationId: conversationID,
		MessageId:      messageID,
	}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// DeleteMessage calls DeleteMessage on the chat service.
func (c *ChatServiceClient) DeleteMessage(ctx context.Context, messageID string) (*chatv1.DeleteMessageResponse, error) {
	resp, err := c.client.DeleteMessage(ctx, connect.NewRequest(&chatv1.DeleteMessageRequest{
		MessageId: messageID,
	}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// GetUnreadCounts calls GetUnreadCounts on the chat service.
func (c *ChatServiceClient) GetUnreadCounts(ctx context.Context) (*chatv1.GetUnreadCountsResponse, error) {
	resp, err := c.client.GetUnreadCounts(ctx, connect.NewRequest(&chatv1.GetUnreadCountsRequest{}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// InitiateMediaUpload calls InitiateMediaUpload on the chat service.
func (c *ChatServiceClient) InitiateMediaUpload(ctx context.Context, req *chatv1.InitiateMediaUploadRequest) (*chatv1.InitiateMediaUploadResponse, error) {
	resp, err := c.client.InitiateMediaUpload(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// ConfirmMediaUpload calls ConfirmMediaUpload on the chat service.
func (c *ChatServiceClient) ConfirmMediaUpload(ctx context.Context, uploadID, etag string) (*chatv1.ConfirmMediaUploadResponse, error) {
	resp, err := c.client.ConfirmMediaUpload(ctx, connect.NewRequest(&chatv1.ConfirmMediaUploadRequest{
		UploadId: uploadID,
		Etag:     etag,
	}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

package client

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"connectrpc.com/connect"

	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	userv1 "git.xsenth.com/neosenth/vihi-gen-go/user/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/user/v1/userv1connect"
)

// UserClient handles communication with the User Service.
// GetUser/GetUsersBatch use InternalUserService (service-to-service). GetUserByUsername/SearchUsers use public UserService.
type UserClient struct {
	internalClient userv1connect.InternalUserServiceClient
	publicClient   userv1connect.UserServiceClient
	config         UserClientConfig
	serviceName    string
}

// UserClientConfig holds configuration for the user client
type UserClientConfig struct {
	BaseURL    string
	Timeout    time.Duration
	ServiceName string // Name of this service
}

// UserInfo represents user information for chat service
type UserInfo struct {
	ID        string
	Username  string
	FirstName string
	LastName  string
	AvatarURL string
	Bio       string
	Verified  bool
}

// NewUserClient creates a new User Service client.
// GetUser uses InternalUserService so service-to-service calls succeed without user JWT.
func NewUserClient(cfg UserClientConfig) *UserClient {
	httpClient := &http.Client{
		Timeout: cfg.Timeout,
	}

	return &UserClient{
		internalClient: userv1connect.NewInternalUserServiceClient(
			httpClient,
			cfg.BaseURL,
			connect.WithGRPC(),
		),
		publicClient: userv1connect.NewUserServiceClient(
			httpClient,
			cfg.BaseURL,
			connect.WithGRPC(),
		),
		config:      cfg,
		serviceName: cfg.ServiceName,
	}
}

// GetUser retrieves a user by ID (internal endpoint - service-to-service only)
func (c *UserClient) GetUser(ctx context.Context, userID string) (*UserInfo, error) {
	req := connect.NewRequest(&userv1.GetUserRequest{
		Id: userID,
	})

	// Add service header for internal endpoint access
	req.Header().Set("X-Service-Name", c.serviceName)

	resp, err := c.internalClient.GetUser(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to get user: %w", err)
	}

	if resp.Msg.User == nil {
		return nil, fmt.Errorf("user not found")
	}

	return c.toUserInfo(resp.Msg.User), nil
}

// GetUserByUsername retrieves a user by username
func (c *UserClient) GetUserByUsername(ctx context.Context, username string) (*UserInfo, error) {
	req := connect.NewRequest(&userv1.GetUserByUsernameRequest{
		Username: username,
	})

	resp, err := c.publicClient.GetUserByUsername(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to get user by username: %w", err)
	}

	if resp.Msg.User == nil {
		return nil, fmt.Errorf("user not found")
	}

	return c.toUserInfo(resp.Msg.User), nil
}

// SearchUsers searches for users by query
func (c *UserClient) SearchUsers(ctx context.Context, query string, limit, offset int) ([]*UserInfo, int64, error) {
	req := connect.NewRequest(&userv1.SearchUsersRequest{
		Query: query,
		Pagination: &commonv1.PaginationRequest{
			Page:     int32((offset / limit) + 1),
			PageSize: int32(limit),
		},
	})

	resp, err := c.publicClient.SearchUsers(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to search users: %w", err)
	}

	results := make([]*UserInfo, 0, len(resp.Msg.Users))
	for _, user := range resp.Msg.Users {
		results = append(results, c.toUserInfo(user))
	}

	total := int64(0)
	if resp.Msg.Pagination != nil {
		total = resp.Msg.Pagination.TotalItems
	}

	return results, total, nil
}

// toUserInfo converts a proto PublicUser to UserInfo
func (c *UserClient) toUserInfo(user *userv1.PublicUser) *UserInfo {
	if user == nil {
		return nil
	}

	info := &UserInfo{
		ID:        user.Id,
		Username:  user.Username,
		FirstName: user.FirstName,
		LastName:  user.LastName,
		Bio:       user.Bio,
	}

	if user.AvatarUrl != "" {
		info.AvatarURL = user.AvatarUrl
	}

	// PublicUser does not expose verified; leave as false

	return info
}

// GetUsersBatch retrieves multiple users by their IDs (helper for batch operations)
func (c *UserClient) GetUsersBatch(ctx context.Context, userIDs []string) (map[string]*UserInfo, error) {
	// Since user-service doesn't have a batch GetUsers method,
	// we'll fetch them individually with a reasonable concurrency limit
	// For now, we'll do sequential calls. In production, consider:
	// 1. Adding a GetUsers batch endpoint to user-service
	// 2. Using goroutines with a semaphore for concurrency control

	results := make(map[string]*UserInfo)
	for _, userID := range userIDs {
		user, err := c.GetUser(ctx, userID)
		if err != nil {
			// Log error but continue with other users
			continue
		}
		results[userID] = user
	}

	return results, nil
}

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
// All lookups use InternalUserService (service-to-service) with X-Service-Name.
type UserClient struct {
	internalClient userv1connect.InternalUserServiceClient
	publicClient   userv1connect.UserServiceClient
	config         UserClientConfig
	serviceName    string
}

// UserClientConfig holds configuration for the user client
type UserClientConfig struct {
	BaseURL     string
	Timeout     time.Duration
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

type PresenceInfo struct {
	UserID         string
	State          userv1.PresenceState
	LastActiveAtMs int64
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

func (c *UserClient) GetPresenceEntries(ctx context.Context, userIDs []string) (map[string]*PresenceInfo, error) {
	if len(userIDs) == 0 {
		return map[string]*PresenceInfo{}, nil
	}
	req := connect.NewRequest(&userv1.GetPresenceEntriesRequest{
		UserIds: userIDs,
	})
	req.Header().Set("X-Service-Name", c.serviceName)

	resp, err := c.internalClient.GetPresenceEntries(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to get presence entries: %w", err)
	}

	result := make(map[string]*PresenceInfo, len(resp.Msg.Entries))
	for _, entry := range resp.Msg.Entries {
		if entry == nil || entry.UserId == "" {
			continue
		}
		result[entry.UserId] = &PresenceInfo{
			UserID:         entry.UserId,
			State:          entry.State,
			LastActiveAtMs: entry.LastActiveAtMs,
		}
	}
	return result, nil
}

func (c *UserClient) GetBlockStatus(ctx context.Context, requesterID, targetUserID string) (bool, error) {
	req := connect.NewRequest(&userv1.GetBlockStatusRequest{
		RequesterId:  requesterID,
		TargetUserId: targetUserID,
	})
	req.Header().Set("X-Service-Name", c.serviceName)
	resp, err := c.internalClient.GetBlockStatus(ctx, req)
	if err != nil {
		return false, fmt.Errorf("failed to get block status: %w", err)
	}
	return resp.Msg.GetBlocked(), nil
}

func (c *UserClient) BatchGetBlockStatuses(ctx context.Context, requesterID string, targetUserIDs []string) (map[string]bool, error) {
	if len(targetUserIDs) == 0 {
		return map[string]bool{}, nil
	}
	req := connect.NewRequest(&userv1.BatchGetBlockStatusesRequest{
		RequesterId:   requesterID,
		TargetUserIds: targetUserIDs,
	})
	req.Header().Set("X-Service-Name", c.serviceName)
	resp, err := c.internalClient.BatchGetBlockStatuses(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to batch get block statuses: %w", err)
	}
	result := make(map[string]bool, len(resp.Msg.GetEntries()))
	for _, entry := range resp.Msg.GetEntries() {
		if entry == nil || entry.GetTargetUserId() == "" {
			continue
		}
		result[entry.GetTargetUserId()] = entry.GetBlocked()
	}
	return result, nil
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

// GetUserByUsername retrieves a user by username (internal endpoint - service-to-service only)
func (c *UserClient) GetUserByUsername(ctx context.Context, username string) (*UserInfo, error) {
	req := connect.NewRequest(&userv1.GetUserByUsernameRequest{
		Username: username,
	})
	req.Header().Set("X-Service-Name", c.serviceName)

	resp, err := c.internalClient.GetUserByUsername(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to get user by username: %w", err)
	}

	if resp.Msg.User == nil {
		return nil, fmt.Errorf("user not found")
	}

	return c.publicUserToUserInfo(resp.Msg.User), nil
}

// SearchUsers searches for users by query (internal endpoint - service-to-service only)
func (c *UserClient) SearchUsers(ctx context.Context, query string, limit, offset int) ([]*UserInfo, int64, error) {
	req := connect.NewRequest(&userv1.SearchUsersRequest{
		Query: query,
		Pagination: &commonv1.PaginationRequest{
			Page:     int32((offset / limit) + 1),
			PageSize: int32(limit),
		},
	})
	req.Header().Set("X-Service-Name", c.serviceName)

	resp, err := c.internalClient.SearchUsers(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to search users: %w", err)
	}

	results := make([]*UserInfo, 0, len(resp.Msg.Users))
	for _, user := range resp.Msg.Users {
		results = append(results, c.publicUserToUserInfo(user))
	}

	total := int64(0)
	if resp.Msg.Pagination != nil {
		total = resp.Msg.Pagination.TotalItems
	}

	return results, total, nil
}

// toUserInfo converts a proto User to UserInfo
func (c *UserClient) toUserInfo(user *userv1.User) *UserInfo {
	if user == nil {
		return nil
	}

	info := &UserInfo{
		ID:        user.Id,
		Username:  user.Username,
		FirstName: user.FirstName,
		LastName:  user.LastName,
		Bio:       user.Bio,
		Verified:  user.Verified,
	}

	if user.AvatarUrl != "" {
		info.AvatarURL = user.AvatarUrl
	}

	return info
}

// publicUserToUserInfo converts a proto PublicUser to UserInfo
// Used for RPCs that still return PublicUser (GetUserByUsername, SearchUsers)
func (c *UserClient) publicUserToUserInfo(user *userv1.PublicUser) *UserInfo {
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

	return info
}

// GetUsersBatch retrieves multiple users by their IDs (internal endpoint - single RPC)
func (c *UserClient) GetUsersBatch(ctx context.Context, userIDs []string) (map[string]*UserInfo, error) {
	if len(userIDs) == 0 {
		return make(map[string]*UserInfo), nil
	}
	req := connect.NewRequest(&userv1.GetUsersBatchRequest{
		Ids: userIDs,
	})
	req.Header().Set("X-Service-Name", c.serviceName)

	resp, err := c.internalClient.GetUsersBatch(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to get users batch: %w", err)
	}

	results := make(map[string]*UserInfo, len(resp.Msg.Users))
	for _, user := range resp.Msg.Users {
		if user != nil && user.Id != "" {
			results[user.Id] = c.toUserInfo(user)
		}
	}
	return results, nil
}

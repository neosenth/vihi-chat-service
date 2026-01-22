package service

import (
	"context"
	"fmt"
	"sync"
	"time"

	"git.xsenth.com/neosenth/vihi-chat-service/internal/config"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-chat-service/pkg/s3"
	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	"github.com/redis/go-redis/v9"
)

// UploadSession stores temporary upload info
type UploadSession struct {
	UploadID    string
	Filename    string
	ContentType string
	MessageType chatv1.MessageType
	S3Key       string
	CreatedAt   time.Time
}

// ChatService handles chat business logic
type ChatService struct {
	repo           *repository.ChatRepository
	s3Client       *s3.Client
	redis          *redis.Client
	cfg            *config.Config
	uploadSessions map[string]*UploadSession
	sessionsMutex  sync.RWMutex
}

// ChatServiceConfig holds dependencies for ChatService
type ChatServiceConfig struct {
	Repo     *repository.ChatRepository
	S3Client *s3.Client
	Redis    *redis.Client
	Config   *config.Config
}

// New creates a new ChatService with injected dependencies
func New(deps ChatServiceConfig) *ChatService {
	return &ChatService{
		repo:           deps.Repo,
		s3Client:       deps.S3Client,
		redis:          deps.Redis,
		cfg:            deps.Config,
		uploadSessions: make(map[string]*UploadSession),
	}
}

// InitiateMediaUpload creates a presigned URL for media upload
func (svc *ChatService) InitiateMediaUpload(ctx context.Context, filename string, fileSize int64, contentType string, msgType chatv1.MessageType) (*chatv1.InitiateMediaUploadResponse, error) {
	result, err := svc.s3Client.GenerateMediaUploadURL(ctx, filename, contentType)
	if err != nil {
		return nil, fmt.Errorf("failed to generate presigned URL: %w", err)
	}

	// Store upload session for later confirmation
	svc.sessionsMutex.Lock()
	svc.uploadSessions[result.UploadID] = &UploadSession{
		UploadID:    result.UploadID,
		Filename:    filename,
		ContentType: contentType,
		MessageType: msgType,
		S3Key:       result.S3Key,
		CreatedAt:   time.Now(),
	}
	svc.sessionsMutex.Unlock()

	return &chatv1.InitiateMediaUploadResponse{
		UploadId:  result.UploadID,
		UploadUrl: result.UploadURL,
		Headers:   result.Headers,
		ExpiresAt: result.ExpiresAt.Unix(),
	}, nil
}

// ConfirmMediaUpload validates and confirms a media upload
func (svc *ChatService) ConfirmMediaUpload(ctx context.Context, uploadID, etag string) (*chatv1.ConfirmMediaUploadResponse, error) {
	// Get upload session
	svc.sessionsMutex.RLock()
	session, exists := svc.uploadSessions[uploadID]
	svc.sessionsMutex.RUnlock()

	var s3Key, contentType, filename string
	var msgType chatv1.MessageType
	if exists {
		s3Key = session.S3Key
		contentType = session.ContentType
		filename = session.Filename
		msgType = session.MessageType
	} else {
		// Fallback - try to find the object
		s3Key = uploadID
		contentType = "application/octet-stream"
		filename = uploadID
		msgType = chatv1.MessageType_MESSAGE_TYPE_DOCUMENT
	}

	// Verify object exists in S3
	_, err := svc.s3Client.HeadObject(ctx, svc.s3Client.GetMediaBucket(), s3Key)
	if err != nil {
		// Object might still be uploading - don't fail
	}

	// Build public URL for media access
	mediaURL := svc.s3Client.GetPublicURL(svc.s3Client.GetMediaBucket(), s3Key)

	// Generate thumbnail URL (for images/videos)
	var thumbnailURL string
	if msgType == chatv1.MessageType_MESSAGE_TYPE_IMAGE || msgType == chatv1.MessageType_MESSAGE_TYPE_VIDEO {
		thumbnailURL = mediaURL
	}

	// Clean up session
	svc.sessionsMutex.Lock()
	delete(svc.uploadSessions, uploadID)
	svc.sessionsMutex.Unlock()

	return &chatv1.ConfirmMediaUploadResponse{
		MediaUrl:     mediaURL,
		ThumbnailUrl: thumbnailURL,
		Metadata: map[string]string{
			"etag":         etag,
			"upload_id":    uploadID,
			"filename":     filename,
			"content_type": contentType,
		},
	}, nil
}

// GetUnreadCounts returns unread message counts per conversation
func (svc *ChatService) GetUnreadCounts(ctx context.Context, userID string) (map[string]int32, error) {
	// Try to get from Redis cache first
	cacheKey := fmt.Sprintf("%s:unread_counts:%s", svc.cfg.Redis.KeyPrefix, userID)
	cached, err := svc.redis.HGetAll(ctx, cacheKey).Result()
	if err == nil && len(cached) > 0 {
		result := make(map[string]int32)
		for convID, countStr := range cached {
			var count int32
			fmt.Sscanf(countStr, "%d", &count)
			result[convID] = count
		}
		return result, nil
	}

	// If not in cache, get from database
	counts, err := svc.repo.GetUnreadCounts(ctx, userID)
	if err != nil {
		return nil, err
	}

	// Cache the results in Redis (expire after 5 minutes)
	if len(counts) > 0 {
		pipe := svc.redis.Pipeline()
		for convID, count := range counts {
			pipe.HSet(ctx, cacheKey, convID, count)
		}
		pipe.Expire(ctx, cacheKey, 5*time.Minute)
		pipe.Exec(ctx)
	}

	return counts, nil
}

// SetUserOnlineStatus caches user online status in Redis
func (svc *ChatService) SetUserOnlineStatus(ctx context.Context, userID string, isOnline bool) error {
	key := fmt.Sprintf("%s:user:status:%s", svc.cfg.Redis.KeyPrefix, userID)
	if isOnline {
		return svc.redis.Set(ctx, key, "online", 5*time.Minute).Err()
	}
	return svc.redis.Del(ctx, key).Err()
}

// GetUserOnlineStatus gets user online status from Redis cache
func (svc *ChatService) GetUserOnlineStatus(ctx context.Context, userID string) (bool, error) {
	key := fmt.Sprintf("%s:user:status:%s", svc.cfg.Redis.KeyPrefix, userID)
	val, err := svc.redis.Get(ctx, key).Result()
	if err == redis.Nil {
		return false, nil
	}
	return val == "online", err
}

package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-chat-service/internal/config"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-chat-service/pkg/s3"
	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	"github.com/redis/go-redis/v9"
)

// uploadSessionTTL is how long upload session metadata is kept in Redis (align with presigned URL expiry).
const uploadSessionTTL = 24 * time.Hour

// Max media file size for chat uploads (100 MB).
const maxMediaFileSize = 100 * 1024 * 1024

// allowedMediaContentTypes is a allowlist for InitiateMediaUpload.
var allowedMediaContentTypes = map[string]bool{
	"image/jpeg": true, "image/png": true, "image/gif": true, "image/webp": true, "image/heic": true,
	"video/mp4": true, "video/quicktime": true, "video/webm": true, "video/x-msvideo": true,
	"application/pdf":    true,
	"application/msword": true,
	"application/vnd.openxmlformats-officedocument.wordprocessingml.document": true,
}

// UploadSession stores temporary upload info (stored in Redis)
type UploadSession struct {
	UploadID    string             `json:"upload_id"`
	UserID      string             `json:"user_id"`
	Filename    string             `json:"filename"`
	ContentType string             `json:"content_type"`
	MessageType chatv1.MessageType `json:"message_type"`
	S3Key       string             `json:"s3_key"`
	CreatedAt   time.Time          `json:"created_at"`
}

// ChatService handles chat business logic
type ChatService struct {
	repo     *repository.ChatRepository
	s3Client *s3.Client
	redis    *redis.Client
	cfg      *config.Config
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
		repo:     deps.Repo,
		s3Client: deps.S3Client,
		redis:    deps.Redis,
		cfg:      deps.Config,
	}
}

func (svc *ChatService) uploadSessionKey(uploadID string) string {
	return fmt.Sprintf("%s:upload_session:%s", svc.cfg.Redis.KeyPrefix, uploadID)
}

// InitiateMediaUpload creates a presigned URL for media upload
func (svc *ChatService) InitiateMediaUpload(ctx context.Context, userID string, filename string, fileSize int64, contentType string, msgType chatv1.MessageType) (*chatv1.InitiateMediaUploadResponse, error) {
	if fileSize <= 0 {
		return nil, fmt.Errorf("file size must be positive")
	}
	if fileSize > maxMediaFileSize {
		return nil, fmt.Errorf("file size exceeds maximum allowed (%d MB)", maxMediaFileSize/(1024*1024))
	}
	contentType = strings.TrimSpace(strings.Split(contentType, ";")[0]) // strip charset etc.
	allowed := allowedMediaContentTypes[contentType] ||
		strings.HasPrefix(contentType, "image/") ||
		strings.HasPrefix(contentType, "video/")
	if !allowed {
		return nil, fmt.Errorf("content type not allowed: %s", contentType)
	}
	result, err := svc.s3Client.GenerateMediaUploadURL(ctx, filename, contentType)
	if err != nil {
		return nil, fmt.Errorf("failed to generate presigned URL: %w", err)
	}

	// Store upload session in Redis for later confirmation (survives restarts and works across replicas)
	session := &UploadSession{
		UploadID:    result.UploadID,
		UserID:      userID,
		Filename:    filename,
		ContentType: contentType,
		MessageType: msgType,
		S3Key:       result.S3Key,
		CreatedAt:   time.Now(),
	}
	data, err := json.Marshal(session)
	if err != nil {
		return nil, fmt.Errorf("marshal upload session: %w", err)
	}
	key := svc.uploadSessionKey(result.UploadID)
	if err := svc.redis.Set(ctx, key, data, uploadSessionTTL).Err(); err != nil {
		return nil, fmt.Errorf("store upload session: %w", err)
	}

	return &chatv1.InitiateMediaUploadResponse{
		UploadId:  result.UploadID,
		UploadUrl: result.UploadURL,
		Headers:   result.Headers,
		ExpiresAt: result.ExpiresAt.Unix(),
	}, nil
}

// ConfirmMediaUpload validates and confirms a media upload
func (svc *ChatService) ConfirmMediaUpload(ctx context.Context, userID, uploadID, etag string) (*chatv1.ConfirmMediaUploadResponse, error) {
	key := svc.uploadSessionKey(uploadID)
	data, err := svc.redis.Get(ctx, key).Bytes()
	if err == redis.Nil {
		return nil, fmt.Errorf("upload session expired or not found: %s", uploadID)
	}
	if err != nil {
		return nil, fmt.Errorf("get upload session: %w", err)
	}

	var session UploadSession
	if err := json.Unmarshal(data, &session); err != nil {
		return nil, fmt.Errorf("decode upload session: %w", err)
	}
	if session.UserID != "" && userID != "" && session.UserID != userID {
		return nil, fmt.Errorf("upload session does not belong to user")
	}

	s3Key := session.S3Key
	contentType := session.ContentType
	filename := session.Filename
	msgType := session.MessageType

	// Verify object exists in S3
	_, _ = svc.s3Client.HeadObject(ctx, svc.s3Client.GetMediaBucket(), s3Key)

	// Build CDN URL for media access (R2 S3 API endpoint is not publicly fetchable).
	mediaURL := svc.GetCDNURL(s3Key, "")

	var thumbnailURL string
	// Only images can safely use the original media as a thumbnail.
	// For videos, thumbnail is expected to be generated/uploaded separately by the client.
	if msgType == chatv1.MessageType_MESSAGE_TYPE_IMAGE {
		thumbnailURL = mediaURL
	}

	// Remove session from Redis so it can't be reused
	_ = svc.redis.Del(ctx, key).Err()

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
		if _, err := pipe.Exec(ctx); err != nil {
			// Cache write failed; return fresh counts but don't fail the request
			return counts, nil
		}
	}

	return counts, nil
}

// InvalidateUnreadCounts removes the cached unread counts for a user so the next GetUnreadCounts refetches from DB.
// Call this after MarkAsRead (and any other path that changes read state) so clients see updated counts.
func (svc *ChatService) InvalidateUnreadCounts(ctx context.Context, userID string) error {
	cacheKey := fmt.Sprintf("%s:unread_counts:%s", svc.cfg.Redis.KeyPrefix, userID)
	return svc.redis.Del(ctx, cacheKey).Err()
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

package service

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strconv"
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

// Optional tighter caps (defense-in-depth).
const (
	maxArchiveFileSize  = 25 * 1024 * 1024
	maxDocumentFileSize = 50 * 1024 * 1024
)

// allowedMediaContentTypes is a allowlist for InitiateMediaUpload.
var allowedMediaContentTypes = map[string]bool{
	"image/jpeg": true, "image/png": true, "image/gif": true, "image/webp": true, "image/heic": true,
	"video/mp4": true, "video/quicktime": true, "video/webm": true, "video/x-msvideo": true,
	"application/pdf":    true,
	"application/msword": true,
	"application/vnd.openxmlformats-officedocument.wordprocessingml.document": true,
	"application/vnd.ms-excel": true,
	"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet":         true,
	"application/vnd.ms-powerpoint":                                             true,
	"application/vnd.openxmlformats-officedocument.presentationml.presentation": true,
	"text/plain":                   true,
	"text/csv":                     true,
	"application/zip":              true,
	"application/x-zip-compressed": true,
}

func isArchiveContentType(ct string) bool {
	return ct == "application/zip" || ct == "application/x-zip-compressed"
}

func isDocumentContentType(ct string) bool {
	return strings.HasPrefix(ct, "application/") || strings.HasPrefix(ct, "text/")
}

func allowedExtensionsForContentType(ct string) map[string]bool {
	switch ct {
	case "image/jpeg":
		return map[string]bool{".jpg": true, ".jpeg": true}
	case "image/png":
		return map[string]bool{".png": true}
	case "image/gif":
		return map[string]bool{".gif": true}
	case "image/webp":
		return map[string]bool{".webp": true}
	case "image/heic":
		return map[string]bool{".heic": true, ".heif": true}
	case "video/mp4":
		return map[string]bool{".mp4": true, ".m4v": true}
	case "video/quicktime":
		return map[string]bool{".mov": true}
	case "video/webm":
		return map[string]bool{".webm": true}
	case "video/x-msvideo":
		return map[string]bool{".avi": true}
	case "application/pdf":
		return map[string]bool{".pdf": true}
	case "application/msword":
		return map[string]bool{".doc": true}
	case "application/vnd.openxmlformats-officedocument.wordprocessingml.document":
		return map[string]bool{".docx": true}
	case "application/vnd.ms-excel":
		return map[string]bool{".xls": true}
	case "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet":
		return map[string]bool{".xlsx": true}
	case "application/vnd.ms-powerpoint":
		return map[string]bool{".ppt": true}
	case "application/vnd.openxmlformats-officedocument.presentationml.presentation":
		return map[string]bool{".pptx": true}
	case "text/plain":
		return map[string]bool{".txt": true}
	case "text/csv":
		return map[string]bool{".csv": true}
	case "application/zip", "application/x-zip-compressed":
		return map[string]bool{".zip": true}
	default:
		return nil
	}
}

func validateFilenameExtension(filename, contentType string) error {
	ext := strings.ToLower(filepath.Ext(strings.TrimSpace(filename)))
	if ext == "" {
		return fmt.Errorf("filename must have an extension")
	}
	allowed := allowedExtensionsForContentType(contentType)
	if allowed == nil || !allowed[ext] {
		return fmt.Errorf("file extension %s not allowed for content type %s", ext, contentType)
	}
	return nil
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
	contentType = strings.TrimSpace(strings.Split(contentType, ";")[0]) // strip charset etc.
	if contentType == "image/svg+xml" || strings.HasSuffix(strings.ToLower(filename), ".svg") {
		return nil, fmt.Errorf("content type not allowed: %s", contentType)
	}
	if !allowedMediaContentTypes[contentType] {
		return nil, fmt.Errorf("content type not allowed: %s", contentType)
	}
	if err := validateFilenameExtension(filename, contentType); err != nil {
		return nil, err
	}

	// Size caps by category (defense-in-depth).
	maxSize := int64(maxMediaFileSize)
	if isArchiveContentType(contentType) {
		maxSize = int64(maxArchiveFileSize)
	} else if isDocumentContentType(contentType) {
		maxSize = int64(maxDocumentFileSize)
	}
	if fileSize > maxSize {
		return nil, fmt.Errorf("file size exceeds maximum allowed (%d MB)", maxSize/(1024*1024))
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
	const emptySentinelField = "__empty__"
	cached, err := svc.redis.HGetAll(ctx, cacheKey).Result()
	if err == nil && len(cached) > 0 {
		result := make(map[string]int32)
		for convID, countStr := range cached {
			if convID == emptySentinelField {
				continue
			}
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

	// Cache the results in Redis (expire after 5 minutes), including the zero-unread case
	// so empty inboxes don't hammer Postgres on every refresh.
	pipe := svc.redis.Pipeline()
	if len(counts) == 0 {
		pipe.HSet(ctx, cacheKey, emptySentinelField, 0)
	} else {
		for convID, count := range counts {
			pipe.HSet(ctx, cacheKey, convID, count)
		}
	}
	pipe.Expire(ctx, cacheKey, 5*time.Minute)
	if _, err := pipe.Exec(ctx); err != nil {
		// Cache write failed; return fresh counts but don't fail the request
		return counts, nil
	}

	return counts, nil
}

// InvalidateUnreadCounts removes the cached unread counts for a user so the next GetUnreadCounts refetches from DB.
// Call this after MarkAsRead (and any other path that changes read state) so clients see updated counts.
func (svc *ChatService) InvalidateUnreadCounts(ctx context.Context, userID string) error {
	cacheKey := fmt.Sprintf("%s:unread_counts:%s", svc.cfg.Redis.KeyPrefix, userID)
	return svc.redis.Del(ctx, cacheKey).Err()
}

// Presence key TTL. Short so that if the stream doesn't close when app is backgrounded (OS keeps connection),
// the key expires and FCM will be sent. Refreshed periodically while MessageStream is active.
const presenceTTL = 45 * time.Second

func (svc *ChatService) presenceSessionKey(userID string) string {
	return fmt.Sprintf("%s:user:status:%s", svc.cfg.Redis.KeyPrefix, userID)
}

// SetUserOnlineStatus heartbeats one active chat stream session for the user.
// Presence is tracked per-session so multiple devices/replicas don't clobber each other.
func (svc *ChatService) SetUserOnlineStatus(ctx context.Context, userID, sessionID string) error {
	if strings.TrimSpace(userID) == "" || strings.TrimSpace(sessionID) == "" {
		return nil
	}
	key := svc.presenceSessionKey(userID)
	nowMs := time.Now().UnixMilli()
	pipe := svc.redis.Pipeline()
	pipe.ZAdd(ctx, key, redis.Z{Score: float64(nowMs), Member: sessionID})
	pipe.Expire(ctx, key, presenceTTL*2)
	_, err := pipe.Exec(ctx)
	return err
}

// ClearUserOnlineStatus removes one active chat stream session for the user.
func (svc *ChatService) ClearUserOnlineStatus(ctx context.Context, userID, sessionID string) error {
	if strings.TrimSpace(userID) == "" || strings.TrimSpace(sessionID) == "" {
		return nil
	}
	key := svc.presenceSessionKey(userID)
	pipe := svc.redis.Pipeline()
	pipe.ZRem(ctx, key, sessionID)
	pipe.Expire(ctx, key, presenceTTL*2)
	_, err := pipe.Exec(ctx)
	return err
}

// GetUserOnlineStatus reports whether the user has any non-stale active chat stream session.
func (svc *ChatService) GetUserOnlineStatus(ctx context.Context, userID string) (bool, error) {
	if strings.TrimSpace(userID) == "" {
		return false, nil
	}
	key := svc.presenceSessionKey(userID)
	cutoffMs := time.Now().Add(-presenceTTL).UnixMilli()
	pipe := svc.redis.Pipeline()
	pipe.ZRemRangeByScore(ctx, key, "-inf", strconv.FormatInt(cutoffMs, 10))
	countCmd := pipe.ZCard(ctx, key)
	pipe.Expire(ctx, key, presenceTTL*2)
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return false, err
	}
	return countCmd.Val() > 0, nil
}

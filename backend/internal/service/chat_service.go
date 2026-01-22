package service

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/config"
	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/repository"
	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/redis/go-redis/v9"
)

// UploadSession stores temporary upload info
type UploadSession struct {
	UploadID    string
	Filename    string
	ContentType string
	MessageType chatv1.MessageType
	CreatedAt   time.Time
}

type ChatService struct {
	repo           *repository.ChatRepository
	minio          *minio.Client
	redis          *redis.Client
	cfg            *config.Config
	uploadSessions map[string]*UploadSession
	sessionsMutex  sync.RWMutex
}

func New(repo *repository.ChatRepository) *ChatService {
	cfg := config.Load()

	// MinIO client for internal operations (uses internal endpoint)
	// Use path-style addressing for MinIO compatibility (required for local MinIO)
	minioClient, err := minio.New(cfg.MinIOEndpoint, &minio.Options{
		Creds:       credentials.NewStaticV4(cfg.MinIOAccessKey, cfg.MinIOSecretKey, ""),
		Secure:      false,
		Region:      cfg.S3.Region,
		BucketLookup: minio.BucketLookupPath, // Force path-style for MinIO compatibility
	})
	if err == nil {
		minioClient.SetAppInfo("vihi-chat-service", "1.0.0")
	}
	if err != nil {
		panic(fmt.Sprintf("Failed to initialize MinIO client: %v", err))
	}

	// Initialize MinIO buckets with retry
	ctx := context.Background()
	buckets := []string{"chat-media", "chat-thumbnails"}
	
	for _, bucketName := range buckets {
		// Retry bucket creation up to 3 times
		var exists bool
		for i := 0; i < 3; i++ {
			exists, err = minioClient.BucketExists(ctx, bucketName)
			if err == nil {
				break
			}
			fmt.Printf("⚠️ MinIO connection attempt %d failed: %v\n", i+1, err)
			time.Sleep(time.Second * 2)
		}
		
		if err != nil {
			fmt.Printf("❌ Warning: Could not check bucket %s existence: %v\n", bucketName, err)
			fmt.Printf("   Make sure MinIO is running on %s\n", cfg.MinIOEndpoint)
			continue
		}
		
		if !exists {
			err = minioClient.MakeBucket(ctx, bucketName, minio.MakeBucketOptions{})
			if err != nil {
				fmt.Printf("❌ Warning: Failed to create bucket %s: %v\n", bucketName, err)
				continue
			}
			fmt.Printf("✅ Created bucket: %s\n", bucketName)
		} else {
			fmt.Printf("✅ Bucket exists: %s\n", bucketName)
		}
		
		// Set bucket policy to allow public read/write access
		// This is critical for presigned URLs to work from Android emulator
		policy := fmt.Sprintf(`{
			"Version": "2012-10-17",
			"Statement": [
				{
					"Effect": "Allow",
					"Principal": {"AWS": ["*"]},
					"Action": ["s3:GetBucketLocation", "s3:ListBucket"],
					"Resource": ["arn:aws:s3:::%s"]
				},
				{
					"Effect": "Allow",
					"Principal": {"AWS": ["*"]},
					"Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
					"Resource": ["arn:aws:s3:::%s/*"]
				}
			]
		}`, bucketName, bucketName)
		
		err = minioClient.SetBucketPolicy(ctx, bucketName, policy)
		if err != nil {
			fmt.Printf("⚠️ Warning: Failed to set bucket policy for %s: %v\n", bucketName, err)
			fmt.Printf("   You may need to set bucket policy manually via MinIO console\n")
		} else {
			fmt.Printf("✅ Set public policy for bucket: %s\n", bucketName)
		}
	}

	// Redis client
	redisClient := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisURL,
		Password: "", // no password set
		DB:       0,  // use default DB
	})

	// Test Redis connection with retry
	for i := 0; i < 3; i++ {
		_, err = redisClient.Ping(ctx).Result()
		if err == nil {
			fmt.Println("✅ Redis connected successfully")
			break
		}
		fmt.Printf("⚠️ Redis connection attempt %d failed: %v\n", i+1, err)
		time.Sleep(time.Second * 2)
	}
	if err != nil {
		fmt.Printf("❌ Warning: Could not connect to Redis: %v\n", err)
		fmt.Printf("   Some caching features may not work\n")
	}

	return &ChatService{
		repo:           repo,
		minio:          minioClient,
		redis:          redisClient,
		cfg:            cfg,
		uploadSessions: make(map[string]*UploadSession),
	}
}

func (s *ChatService) InitiateMediaUpload(ctx context.Context, filename string, fileSize int64, contentType string, msgType chatv1.MessageType) (*chatv1.InitiateMediaUploadResponse, error) {
	uploadID := uuid.New().String()
	
	// Determine file extension from filename or content type
	ext := ""
	if idx := strings.LastIndex(filename, "."); idx != -1 {
		ext = filename[idx:]
	} else {
		// Derive extension from content type
		switch {
		case strings.HasPrefix(contentType, "image/jpeg"):
			ext = ".jpg"
		case strings.HasPrefix(contentType, "image/png"):
			ext = ".png"
		case strings.HasPrefix(contentType, "image/gif"):
			ext = ".gif"
		case strings.HasPrefix(contentType, "image/webp"):
			ext = ".webp"
		case strings.HasPrefix(contentType, "video/mp4"):
			ext = ".mp4"
		case strings.HasPrefix(contentType, "video/quicktime"):
			ext = ".mov"
		case strings.HasPrefix(contentType, "application/pdf"):
			ext = ".pdf"
		default:
			ext = ""
		}
	}
	
	// Object key includes extension for proper content-type detection
	objectKey := uploadID + ext

	// Store upload session for later confirmation
	s.sessionsMutex.Lock()
	s.uploadSessions[uploadID] = &UploadSession{
		UploadID:    uploadID,
		Filename:    filename,
		ContentType: contentType,
		MessageType: msgType,
		CreatedAt:   time.Now(),
	}
	s.sessionsMutex.Unlock()

	// Generate presigned PUT URL
	// We use the public URL for Android emulator access
	// Since bucket has public policy, signature modification is OK
	presignedURL, err := s.minio.PresignedPutObject(ctx, "chat-media", objectKey, time.Hour*24)
	if err != nil {
		return nil, fmt.Errorf("failed to generate presigned URL: %w", err)
	}
	
	// Replace hostname for Android emulator access
	uploadURLStr := presignedURL.String()
	if s.cfg.MinIOPublicURL != s.cfg.MinIOEndpoint {
		// Parse the URL and replace the host
		parsedURL, err := url.Parse(uploadURLStr)
		if err == nil {
			// Replace localhost/127.0.0.1 with public URL
			parsedURL.Host = s.cfg.MinIOPublicURL
			uploadURLStr = parsedURL.String()
		}
	}
	
	fmt.Printf("📤 InitiateMediaUpload: uploadID=%s, objectKey=%s, contentType=%s\n", uploadID, objectKey, contentType)
	fmt.Printf("📤 Upload URL: %s\n", uploadURLStr)
	
	return &chatv1.InitiateMediaUploadResponse{
		UploadId:  uploadID,
		UploadUrl: uploadURLStr,
		Headers: map[string]string{
			"Content-Type": contentType,
		},
		ExpiresAt: time.Now().Add(time.Hour * 24).Unix(),
	}, nil
}

func (s *ChatService) ConfirmMediaUpload(ctx context.Context, uploadID, etag string) (*chatv1.ConfirmMediaUploadResponse, error) {
	fmt.Printf("📥 ConfirmMediaUpload: uploadID=%s, etag=%s\n", uploadID, etag)
	
	// Get upload session
	s.sessionsMutex.RLock()
	session, exists := s.uploadSessions[uploadID]
	s.sessionsMutex.RUnlock()
	
	var contentType, filename string
	var msgType chatv1.MessageType
	if exists {
		contentType = session.ContentType
		filename = session.Filename
		msgType = session.MessageType
	} else {
		contentType = "application/octet-stream"
		filename = uploadID
		msgType = chatv1.MessageType_MESSAGE_TYPE_DOCUMENT
	}
	
	// Determine file extension
	ext := ""
	if idx := strings.LastIndex(filename, "."); idx != -1 {
		ext = filename[idx:]
	} else {
		switch {
		case strings.HasPrefix(contentType, "image/jpeg"):
			ext = ".jpg"
		case strings.HasPrefix(contentType, "image/png"):
			ext = ".png"
		case strings.HasPrefix(contentType, "image/gif"):
			ext = ".gif"
		case strings.HasPrefix(contentType, "image/webp"):
			ext = ".webp"
		case strings.HasPrefix(contentType, "video/mp4"):
			ext = ".mp4"
		case strings.HasPrefix(contentType, "video/quicktime"):
			ext = ".mov"
		case strings.HasPrefix(contentType, "application/pdf"):
			ext = ".pdf"
		}
	}
	
	objectKey := uploadID + ext
	
	// Try to verify the upload exists in MinIO
	// Check with extension first, then without
	objInfo, statErr := s.minio.StatObject(ctx, "chat-media", objectKey, minio.StatObjectOptions{})
	if statErr != nil {
		// Try without extension
		objInfo, statErr = s.minio.StatObject(ctx, "chat-media", uploadID, minio.StatObjectOptions{})
		if statErr != nil {
			fmt.Printf("❌ ConfirmMediaUpload: Object not found: %v\n", statErr)
			// Object might not be uploaded yet - we'll still return the URL
			// as the upload might be in progress or the check is too fast
		} else {
			objectKey = uploadID // Use the key without extension
		}
	}
	
	if objInfo.Size > 0 {
		fmt.Printf("✅ ConfirmMediaUpload: Object found, size=%d, contentType=%s\n", objInfo.Size, objInfo.ContentType)
	}

	// Build public URL for media access
	mediaURL := fmt.Sprintf("http://%s/chat-media/%s", s.cfg.MinIOPublicURL, objectKey)
	
	// Generate thumbnail URL (for images/videos)
	thumbnailURL := ""
	if msgType == chatv1.MessageType_MESSAGE_TYPE_IMAGE {
		// Images can use themselves as previews.
		thumbnailURL = mediaURL
	} else if msgType == chatv1.MessageType_MESSAGE_TYPE_VIDEO && statErr == nil && objInfo.Size > 0 {
		// Generate a real JPEG thumbnail and store it in chat-thumbnails bucket.
		thumbKey := uploadID + ".jpg"

		tmpVideo, verr := os.CreateTemp("", "vihi-chat-video-*"+ext)
		if verr != nil {
			fmt.Printf("⚠️ ConfirmMediaUpload: could not create temp video file: %v\n", verr)
		} else {
			tmpVideoPath := tmpVideo.Name()
			// Download object to temp file for ffmpeg seeking.
			obj, gerr := s.minio.GetObject(ctx, "chat-media", objectKey, minio.GetObjectOptions{})
			if gerr != nil {
				fmt.Printf("⚠️ ConfirmMediaUpload: could not fetch object for thumbnail: %v\n", gerr)
			} else {
				_, _ = io.Copy(tmpVideo, obj)
				_ = obj.Close()
			}
			_ = tmpVideo.Close()

			tmpThumb, terr := os.CreateTemp("", "vihi-chat-thumb-*.jpg")
			if terr != nil {
				fmt.Printf("⚠️ ConfirmMediaUpload: could not create temp thumbnail file: %v\n", terr)
			} else {
				tmpThumbPath := tmpThumb.Name()
				_ = tmpThumb.Close()

				thumbCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
				genErr := generateVideoThumbnailFFmpegSvc(thumbCtx, tmpVideoPath, tmpThumbPath)
				cancel()
				if genErr != nil {
					fmt.Printf("⚠️ ConfirmMediaUpload: ffmpeg thumbnail generation failed: %v\n", genErr)
				} else {
					f, oerr := os.Open(tmpThumbPath)
					if oerr != nil {
						fmt.Printf("⚠️ ConfirmMediaUpload: could not open generated thumbnail: %v\n", oerr)
					} else {
						defer f.Close()
						fi, ferr := f.Stat()
						if ferr != nil {
							fmt.Printf("⚠️ ConfirmMediaUpload: could not stat generated thumbnail: %v\n", ferr)
						} else {
							_, perr := s.minio.PutObject(ctx, "chat-thumbnails", thumbKey, f, fi.Size(), minio.PutObjectOptions{
								ContentType: "image/jpeg",
							})
							if perr != nil {
								fmt.Printf("⚠️ ConfirmMediaUpload: failed to upload thumbnail: %v\n", perr)
							} else {
								thumbnailURL = fmt.Sprintf("http://%s/chat-thumbnails/%s", s.cfg.MinIOPublicURL, thumbKey)
								fmt.Printf("🖼️ ConfirmMediaUpload: thumbnail created: %s\n", thumbnailURL)
							}
						}
					}
				}

				_ = os.Remove(tmpThumbPath)
			}

			_ = os.Remove(tmpVideoPath)
		}
	}
	
	// Clean up session
	s.sessionsMutex.Lock()
	delete(s.uploadSessions, uploadID)
	s.sessionsMutex.Unlock()
	
	fmt.Printf("✅ ConfirmMediaUpload: Returning mediaURL=%s\n", mediaURL)

	return &chatv1.ConfirmMediaUploadResponse{
		MediaUrl:     mediaURL,
		ThumbnailUrl: thumbnailURL,
		Metadata: map[string]string{
			"etag":         etag,
			"upload_id":    uploadID,
			"filename":     filename,
			"content_type": contentType,
			"thumbnail_url": thumbnailURL,
		},
	}, nil
}

func generateVideoThumbnailFFmpegSvc(ctx context.Context, inputPath, outputPath string) error {
	// Try grabbing a frame around 1s; fall back to 0s for very short clips.
	try := func(seek string) error {
		cmd := exec.CommandContext(
			ctx,
			"ffmpeg",
			"-y",
			"-hide_banner",
			"-loglevel", "error",
			"-ss", seek,
			"-i", inputPath,
			"-frames:v", "1",
			"-vf", "scale='min(480,iw)':-2",
			"-q:v", "4",
			outputPath,
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("ffmpeg failed: %w: %s", err, strings.TrimSpace(string(out)))
		}
		return nil
	}

	if err := try("00:00:01.000"); err != nil {
		return try("00:00:00.000")
	}
	return nil
}

func (s *ChatService) GetUnreadCounts(ctx context.Context, userID string) (map[string]int32, error) {
	// Try to get from Redis cache first
	cacheKey := fmt.Sprintf("unread_counts:%s", userID)
	cached, err := s.redis.HGetAll(ctx, cacheKey).Result()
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
	counts, err := s.repo.GetUnreadCounts(ctx, userID)
	if err != nil {
		return nil, err
	}

	// Cache the results in Redis (expire after 5 minutes)
	if len(counts) > 0 {
		pipe := s.redis.Pipeline()
		for convID, count := range counts {
			pipe.HSet(ctx, cacheKey, convID, count)
		}
		pipe.Expire(ctx, cacheKey, 5*time.Minute)
		pipe.Exec(ctx)
	}

	return counts, nil
}

// SetUserOnlineStatus caches user online status in Redis
func (s *ChatService) SetUserOnlineStatus(ctx context.Context, userID string, isOnline bool) error {
	key := fmt.Sprintf("user:status:%s", userID)
	if isOnline {
		return s.redis.Set(ctx, key, "online", 5*time.Minute).Err()
	}
	return s.redis.Del(ctx, key).Err()
}

// GetUserOnlineStatus gets user online status from Redis cache
func (s *ChatService) GetUserOnlineStatus(ctx context.Context, userID string) (bool, error) {
	key := fmt.Sprintf("user:status:%s", userID)
	val, err := s.redis.Get(ctx, key).Result()
	if err == redis.Nil {
		return false, nil
	}
	return val == "online", err
}

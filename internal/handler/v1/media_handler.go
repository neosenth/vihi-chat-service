package v1

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/config"
	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/rs/zerolog/log"
)

// DirectMediaUploadHandler handles direct file uploads to MinIO
// This bypasses presigned URL signature issues with Android emulator
func DirectMediaUploadHandler(cfg *config.Config) http.HandlerFunc {
	// Initialize MinIO client
	minioClient, err := minio.New(cfg.MinIOEndpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.MinIOAccessKey, cfg.MinIOSecretKey, ""),
		Secure: false,
	})
	if err != nil {
		log.Error().Err(err).Msg("Failed to initialize MinIO client for direct upload")
	}

	return func(w http.ResponseWriter, r *http.Request) {
		// Handle CORS preflight
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-User-ID, X-Filename, X-Content-Type")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		if r.Method != "POST" {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if minioClient == nil {
			http.Error(w, "MinIO client not initialized", http.StatusInternalServerError)
			return
		}

		// Get metadata from headers
		filename := r.Header.Get("X-Filename")
		contentType := r.Header.Get("X-Content-Type")
		if contentType == "" {
			contentType = r.Header.Get("Content-Type")
		}
		if contentType == "" || contentType == "application/octet-stream" {
			// Try to detect from filename
			contentType = detectContentType(filename)
		}

		log.Info().
			Str("filename", filename).
			Str("content_type", contentType).
			Int64("content_length", r.ContentLength).
			Msg("📤 Direct media upload started")

		// Generate unique object key
		uploadID := uuid.New().String()
		ext := getExtension(filename, contentType)
		objectKey := uploadID + ext

		defer r.Body.Close()

		size := r.ContentLength
		if size <= 0 {
			http.Error(w, "missing content length", http.StatusBadRequest)
			return
		}

		log.Info().
			Int64("size", size).
			Str("object_key", objectKey).
			Msg("📤 Uploading to MinIO (stream)")

		// Upload to MinIO
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()

		_, err = minioClient.PutObject(ctx, "chat-media", objectKey,
			r.Body,
			size,
			minio.PutObjectOptions{
				ContentType: contentType,
			})
		if err != nil {
			log.Error().Err(err).Msg("Failed to upload to MinIO")
			http.Error(w, fmt.Sprintf("Failed to upload: %v", err), http.StatusInternalServerError)
			return
		}

		log.Info().Str("object_key", objectKey).Msg("✅ Upload successful")

		// Prefer serving through backend for video playback (Range support)
		mediaBase := cfg.PublicBaseURL
		if mediaBase == "" {
			scheme := "http"
			if r.TLS != nil {
				scheme = "https"
			}
			mediaBase = fmt.Sprintf("%s://%s", scheme, r.Host)
		}
		mediaURL := fmt.Sprintf("%s/api/media/%s", strings.TrimRight(mediaBase, "/"), objectKey)
		thumbnailURL := ""
		if strings.HasPrefix(contentType, "image/") {
			thumbnailURL = mediaURL
		}

		// Return success response
		response := map[string]interface{}{
			"success":      true,
			"uploadId":     uploadID,
			"mediaUrl":     mediaURL,
			"thumbnailUrl": thumbnailURL,
			"objectKey":    objectKey,
			"contentType":  contentType,
			"size":         size,
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(response)
	}
}

func detectContentType(filename string) string {
	lower := strings.ToLower(filename)
	switch {
	case strings.HasSuffix(lower, ".jpg"), strings.HasSuffix(lower, ".jpeg"):
		return "image/jpeg"
	case strings.HasSuffix(lower, ".png"):
		return "image/png"
	case strings.HasSuffix(lower, ".gif"):
		return "image/gif"
	case strings.HasSuffix(lower, ".webp"):
		return "image/webp"
	case strings.HasSuffix(lower, ".mp4"):
		return "video/mp4"
	case strings.HasSuffix(lower, ".mov"):
		return "video/quicktime"
	case strings.HasSuffix(lower, ".pdf"):
		return "application/pdf"
	case strings.HasSuffix(lower, ".doc"), strings.HasSuffix(lower, ".docx"):
		return "application/msword"
	default:
		return "application/octet-stream"
	}
}

func getExtension(filename, contentType string) string {
	// Try to get extension from filename first
	if idx := strings.LastIndex(filename, "."); idx != -1 {
		return filename[idx:]
	}

	// Fall back to content type
	switch {
	case strings.HasPrefix(contentType, "image/jpeg"):
		return ".jpg"
	case strings.HasPrefix(contentType, "image/png"):
		return ".png"
	case strings.HasPrefix(contentType, "image/gif"):
		return ".gif"
	case strings.HasPrefix(contentType, "image/webp"):
		return ".webp"
	case strings.HasPrefix(contentType, "video/mp4"):
		return ".mp4"
	case strings.HasPrefix(contentType, "video/quicktime"):
		return ".mov"
	case strings.HasPrefix(contentType, "application/pdf"):
		return ".pdf"
	default:
		return ""
	}
}

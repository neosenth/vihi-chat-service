package v1

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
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
	// Use path-style addressing for MinIO compatibility (required for local MinIO)
	minioClient, err := minio.New(cfg.MinIOEndpoint, &minio.Options{
		Creds:        credentials.NewStaticV4(cfg.MinIOAccessKey, cfg.MinIOSecretKey, ""),
		Secure:       false,
		Region:       cfg.S3.Region,
		BucketLookup: minio.BucketLookupPath, // Force path-style for MinIO compatibility
	})
	if err == nil {
		minioClient.SetAppInfo("vihi-chat-service", "1.0.0")
	}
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

		// Upload to MinIO (and tee to disk for video thumbnails)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()

		isVideo := strings.HasPrefix(strings.ToLower(contentType), "video/")
		var (
			teeReader       io.Reader = r.Body
			tempVideoFile   *os.File
			tempVideoPath   string
			shouldMakeThumb bool
		)
		if isVideo {
			// Persist the uploaded bytes to a temp file so ffmpeg can seek.
			f, ferr := os.CreateTemp("", "vihi-chat-video-*"+ext)
			if ferr != nil {
				log.Warn().Err(ferr).Msg("⚠️ Could not create temp file for video thumbnail; skipping thumbnail generation")
			} else {
				tempVideoFile = f
				tempVideoPath = f.Name()
				teeReader = io.TeeReader(r.Body, f)
				shouldMakeThumb = true
			}
		}

		_, err = minioClient.PutObject(ctx, "chat-media", objectKey,
			teeReader,
			size,
			minio.PutObjectOptions{
				ContentType: contentType,
			})
		if tempVideoFile != nil {
			_ = tempVideoFile.Close()
		}
		if err != nil {
			log.Error().Err(err).Msg("Failed to upload to MinIO")
			if tempVideoPath != "" {
				_ = os.Remove(tempVideoPath)
			}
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
		if shouldMakeThumb && tempVideoPath != "" {
			thumbKey := uploadID + ".jpg"
			tmpThumb, terr := os.CreateTemp("", "vihi-chat-thumb-*.jpg")
			if terr != nil {
				log.Warn().Err(terr).Msg("⚠️ Could not create temp thumbnail file; skipping video thumbnail upload")
			} else {
				tmpThumbPath := tmpThumb.Name()
				_ = tmpThumb.Close()

				thumbCtx, tCancel := context.WithTimeout(ctx, 60*time.Second)
				genErr := generateVideoThumbnailFFmpeg(thumbCtx, tempVideoPath, tmpThumbPath)
				tCancel()
				if genErr != nil {
					log.Warn().Err(genErr).Msg("⚠️ ffmpeg thumbnail generation failed; continuing without thumbnail")
				} else {
					f, oerr := os.Open(tmpThumbPath)
					if oerr != nil {
						log.Warn().Err(oerr).Msg("⚠️ Could not open generated thumbnail; continuing without thumbnail")
					} else {
						defer f.Close()
						fi, serr := f.Stat()
						if serr != nil {
							log.Warn().Err(serr).Msg("⚠️ Could not stat generated thumbnail; continuing without thumbnail")
						} else {
							putCtx, pCancel := context.WithTimeout(ctx, 30*time.Second)
							_, perr := minioClient.PutObject(putCtx, "chat-thumbnails", thumbKey, f, fi.Size(), minio.PutObjectOptions{
								ContentType: "image/jpeg",
							})
							pCancel()
							if perr != nil {
								log.Warn().Err(perr).Msg("⚠️ Failed to upload thumbnail to MinIO; continuing without thumbnail")
							} else {
								thumbnailURL = fmt.Sprintf("%s/api/thumbnails/%s", strings.TrimRight(mediaBase, "/"), thumbKey)
								log.Info().Str("thumb_key", thumbKey).Msg("🖼️ Video thumbnail generated and uploaded")
							}
						}
					}
				}
				_ = os.Remove(tmpThumbPath)
			}
			_ = os.Remove(tempVideoPath)
		} else if tempVideoPath != "" {
			_ = os.Remove(tempVideoPath)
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
	case strings.HasSuffix(lower, ".3gp"):
		return "video/3gpp"
	case strings.HasSuffix(lower, ".mkv"):
		return "video/x-matroska"
	case strings.HasSuffix(lower, ".webm"):
		return "video/webm"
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
	case strings.HasPrefix(contentType, "video/3gpp"):
		return ".3gp"
	case strings.HasPrefix(contentType, "video/x-matroska"):
		return ".mkv"
	case strings.HasPrefix(contentType, "video/webm"):
		return ".webm"
	case strings.HasPrefix(contentType, "application/pdf"):
		return ".pdf"
	default:
		return ""
	}
}

func generateVideoThumbnailFFmpeg(ctx context.Context, inputPath, outputPath string) error {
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

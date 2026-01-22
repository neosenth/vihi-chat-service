package v1

import (
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/config"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/rs/zerolog/log"
)

// MediaProxyHandler streams objects from MinIO with Range support.
// Route: /api/media/<objectKey>
func MediaProxyHandler(cfg *config.Config) http.HandlerFunc {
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
		log.Error().Err(err).Msg("Failed to initialize MinIO client for media proxy")
	}

	return func(w http.ResponseWriter, r *http.Request) {
		// CORS (harmless for mobile, helpful for web)
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Range, Content-Type")
		w.Header().Set("Access-Control-Expose-Headers", "Accept-Ranges, Content-Range, Content-Length, Content-Type")
		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		if minioClient == nil {
			http.Error(w, "MinIO client not initialized", http.StatusInternalServerError)
			return
		}

		// Extract object key from path
		objectKey := strings.TrimPrefix(r.URL.Path, "/api/media/")
		objectKey = strings.TrimPrefix(objectKey, "/")
		if objectKey == "" || strings.Contains(objectKey, "..") {
			http.Error(w, "invalid object key", http.StatusBadRequest)
			return
		}

		// Avoid short timeouts for video streaming (Range requests may take time).
		ctx := r.Context()

		stat, err := minioClient.StatObject(ctx, "chat-media", objectKey, minio.StatObjectOptions{})
		if err != nil {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}

		if stat.ContentType != "" {
			w.Header().Set("Content-Type", stat.ContentType)
		}
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Cache-Control", "public, max-age=3600")

		// Handle HEAD quickly
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", stat.Size))
			w.WriteHeader(http.StatusOK)
			return
		}

		// Range support for ExoPlayer (critical for video)
		rangeHeader := r.Header.Get("Range")
		var (
			start int64 = 0
			end   int64 = stat.Size - 1
			is206       = false
		)

		if rangeHeader != "" && strings.HasPrefix(rangeHeader, "bytes=") {
			// bytes=start-end (end optional)
			spec := strings.TrimPrefix(rangeHeader, "bytes=")
			parts := strings.SplitN(spec, "-", 2)
			if len(parts) == 2 {
				if parts[0] != "" {
					if v, err := strconv.ParseInt(parts[0], 10, 64); err == nil {
						start = v
					}
				}
				if parts[1] != "" {
					if v, err := strconv.ParseInt(parts[1], 10, 64); err == nil {
						end = v
					}
				}
				if start < 0 {
					start = 0
				}
				if end >= stat.Size {
					end = stat.Size - 1
				}
				if start <= end && start < stat.Size {
					is206 = true
				}
			}
		}

		if start >= stat.Size {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", stat.Size))
			http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
			return
		}

		var opts minio.GetObjectOptions
		if is206 {
			_ = opts.SetRange(start, end)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, stat.Size))
			w.Header().Set("Content-Length", fmt.Sprintf("%d", (end-start)+1))
			w.WriteHeader(http.StatusPartialContent)
		} else {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", stat.Size))
			w.WriteHeader(http.StatusOK)
		}

		// Stream object (with Range if requested)
		obj, err := minioClient.GetObject(ctx, "chat-media", objectKey, opts)
		if err != nil {
			return
		}
		defer obj.Close()

		_, _ = io.Copy(w, obj)

	}
}

// ThumbnailProxyHandler streams objects from the MinIO thumbnails bucket.
// Route: /api/thumbnails/<objectKey>
func ThumbnailProxyHandler(cfg *config.Config) http.HandlerFunc {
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
		log.Error().Err(err).Msg("Failed to initialize MinIO client for thumbnail proxy")
	}

	return func(w http.ResponseWriter, r *http.Request) {
		// CORS (harmless for mobile, helpful for web)
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Range, Content-Type")
		w.Header().Set("Access-Control-Expose-Headers", "Accept-Ranges, Content-Range, Content-Length, Content-Type")
		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		if minioClient == nil {
			http.Error(w, "MinIO client not initialized", http.StatusInternalServerError)
			return
		}

		// Extract object key from path
		objectKey := strings.TrimPrefix(r.URL.Path, "/api/thumbnails/")
		objectKey = strings.TrimPrefix(objectKey, "/")
		if objectKey == "" || strings.Contains(objectKey, "..") {
			http.Error(w, "invalid object key", http.StatusBadRequest)
			return
		}

		ctx := r.Context()

		stat, err := minioClient.StatObject(ctx, "chat-thumbnails", objectKey, minio.StatObjectOptions{})
		if err != nil {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}

		if stat.ContentType != "" {
			w.Header().Set("Content-Type", stat.ContentType)
		}
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Cache-Control", "public, max-age=86400")

		// Handle HEAD quickly
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", stat.Size))
			w.WriteHeader(http.StatusOK)
			return
		}

		// Range support (not strictly required for images, but cheap and consistent).
		rangeHeader := r.Header.Get("Range")
		var (
			start int64 = 0
			end   int64 = stat.Size - 1
			is206       = false
		)

		if rangeHeader != "" && strings.HasPrefix(rangeHeader, "bytes=") {
			spec := strings.TrimPrefix(rangeHeader, "bytes=")
			parts := strings.SplitN(spec, "-", 2)
			if len(parts) == 2 {
				if parts[0] != "" {
					if v, err := strconv.ParseInt(parts[0], 10, 64); err == nil {
						start = v
					}
				}
				if parts[1] != "" {
					if v, err := strconv.ParseInt(parts[1], 10, 64); err == nil {
						end = v
					}
				}
				if start < 0 {
					start = 0
				}
				if end >= stat.Size {
					end = stat.Size - 1
				}
				if start <= end && start < stat.Size {
					is206 = true
				}
			}
		}

		if start >= stat.Size {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", stat.Size))
			http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
			return
		}

		var opts minio.GetObjectOptions
		if is206 {
			_ = opts.SetRange(start, end)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, stat.Size))
			w.Header().Set("Content-Length", fmt.Sprintf("%d", (end-start)+1))
			w.WriteHeader(http.StatusPartialContent)
		} else {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", stat.Size))
			w.WriteHeader(http.StatusOK)
		}

		obj, err := minioClient.GetObject(ctx, "chat-thumbnails", objectKey, opts)
		if err != nil {
			return
		}
		defer obj.Close()

		_, _ = io.Copy(w, obj)
	}
}


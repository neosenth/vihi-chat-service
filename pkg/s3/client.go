package s3

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
)

// ClientConfig holds the S3 client configuration
type ClientConfig struct {
	Endpoint        string
	Region          string
	AccessKeyID     string
	SecretAccessKey string
	MediaBucket     string // Single bucket for all chat media
	UsePathStyle    bool   // For MinIO compatibility
	UseSSL          bool
	UploadExpiry    time.Duration
}

// Client wraps the S3 SDK client with chat-specific operations
type Client struct {
	s3Client      *s3.Client
	presignClient *s3.PresignClient
	mediaBucket   string
	endpoint      string
	uploadExpiry  time.Duration
	useSSL        bool
}

// NewClient creates a new S3 client
func NewClient(cfg ClientConfig) (*Client, error) {
	region := cfg.Region
	if region == "" {
		region = "us-east-1"
	}

	// Create AWS config
	awsCfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion(region),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			cfg.AccessKeyID,
			cfg.SecretAccessKey,
			"",
		)),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to load AWS config: %w", err)
	}

	// Determine endpoint with proper scheme
	endpoint := cfg.Endpoint
	if endpoint != "" && !strings.HasPrefix(endpoint, "http") {
		scheme := "http"
		if cfg.UseSSL {
			scheme = "https"
		}
		endpoint = fmt.Sprintf("%s://%s", scheme, cfg.Endpoint)
	}

	// Create S3 client with custom endpoint for MinIO
	s3Options := func(o *s3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
		o.UsePathStyle = cfg.UsePathStyle
	}

	s3Client := s3.NewFromConfig(awsCfg, s3Options)
	presignClient := s3.NewPresignClient(s3Client)

	// Set defaults
	uploadExpiry := cfg.UploadExpiry
	if uploadExpiry == 0 {
		uploadExpiry = 24 * time.Hour
	}

	return &Client{
		s3Client:      s3Client,
		presignClient: presignClient,
		mediaBucket:   cfg.MediaBucket,
		endpoint:      cfg.Endpoint,
		uploadExpiry:  uploadExpiry,
		useSSL:        cfg.UseSSL,
	}, nil
}

// EnsureBucket creates bucket if it doesn't exist
func (c *Client) EnsureBucket(ctx context.Context) error {
	_, err := c.s3Client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(c.mediaBucket),
	})
	if err != nil {
		// Bucket doesn't exist, try to create it
		_, err = c.s3Client.CreateBucket(ctx, &s3.CreateBucketInput{
			Bucket: aws.String(c.mediaBucket),
		})
		if err != nil {
			return fmt.Errorf("failed to create bucket %s: %w", c.mediaBucket, err)
		}
	}
	return nil
}

// MediaType defines the type of media being uploaded
type MediaType string

const (
	MediaTypeImage     MediaType = "images"
	MediaTypeVideo     MediaType = "videos"
	MediaTypeFile      MediaType = "files"
	MediaTypeAudio     MediaType = "audio"
	MediaTypeThumbnail MediaType = "thumbnails"
)

// Optimal directory structure (shared bucket, chat prefix):
//   chat/images/{year}/{month}/{uploadId}.{ext}
//   chat/videos/{year}/{month}/{uploadId}.{ext}
//   chat/files/{year}/{month}/{uploadId}.{ext}
//   chat/audio/{year}/{month}/{uploadId}.{ext}
//   chat/thumbnails/{year}/{month}/{uploadId}.{ext}

// GenerateMediaUploadURL generates a presigned URL for uploading media
func (c *Client) GenerateMediaUploadURL(ctx context.Context, filename, contentType string) (*PresignedUploadResult, error) {
	uploadID := uuid.New().String()
	ext := getExtension(filename, contentType)
	mediaType := getMediaType(filename, contentType)

	// Optimal path: chat/{type}/{year}/{month}/{uploadId}.{ext}
	now := time.Now()
	s3Key := fmt.Sprintf("chat/%s/%d/%02d/%s%s", mediaType, now.Year(), now.Month(), uploadID, ext)

	result, err := c.generateSingleUpload(ctx, c.mediaBucket, s3Key, contentType)
	if err != nil {
		return nil, err
	}

	result.UploadID = uploadID
	result.OriginalFilename = filename
	return result, nil
}

// GenerateThumbnailKey generates an S3 key for a thumbnail based on the original media key
func GenerateThumbnailKey(originalKey string) string {
	// Replace the media type prefix with thumbnails/
	parts := strings.SplitN(originalKey, "/", 2)
	if len(parts) == 2 {
		return "thumbnails/" + parts[1]
	}
	return "thumbnails/" + originalKey
}

// PresignedUploadResult contains the result of generating a presigned upload URL
type PresignedUploadResult struct {
	UploadURL        string
	Headers          map[string]string
	ExpiresAt        time.Time
	S3Key            string
	S3Bucket         string
	UploadID         string
	OriginalFilename string
}

// generateSingleUpload generates a presigned URL for a single PUT upload
func (c *Client) generateSingleUpload(ctx context.Context, bucket, key, contentType string) (*PresignedUploadResult, error) {
	expiresAt := time.Now().Add(c.uploadExpiry)

	presignReq, err := c.presignClient.PresignPutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(bucket),
		Key:         aws.String(key),
		ContentType: aws.String(contentType),
	}, s3.WithPresignExpires(c.uploadExpiry))
	if err != nil {
		return nil, fmt.Errorf("failed to generate presigned URL: %w", err)
	}

	headers := make(map[string]string)
	headers["Content-Type"] = contentType
	for key, vals := range presignReq.SignedHeader {
		if len(vals) > 0 {
			headers[key] = vals[0]
		}
	}

	return &PresignedUploadResult{
		UploadURL: presignReq.URL,
		Headers:   headers,
		ExpiresAt: expiresAt,
		S3Key:     key,
		S3Bucket:  bucket,
	}, nil
}

// HeadObject checks if an object exists and returns its metadata
func (c *Client) HeadObject(ctx context.Context, bucket, key string) (*s3.HeadObjectOutput, error) {
	return c.s3Client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
}

// GetObject retrieves an object from S3
func (c *Client) GetObject(ctx context.Context, bucket, key string, rangeHeader string) (*s3.GetObjectOutput, error) {
	input := &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	}
	if rangeHeader != "" {
		input.Range = aws.String(rangeHeader)
	}
	return c.s3Client.GetObject(ctx, input)
}

// UploadObject uploads data directly to S3
func (c *Client) UploadObject(ctx context.Context, bucket, key, contentType string, body io.Reader, size int64) (string, error) {
	output, err := c.s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(bucket),
		Key:           aws.String(key),
		Body:          body,
		ContentType:   aws.String(contentType),
		ContentLength: aws.Int64(size),
	})
	if err != nil {
		return "", fmt.Errorf("failed to upload object: %w", err)
	}

	etag := ""
	if output.ETag != nil {
		etag = *output.ETag
	}
	return etag, nil
}

// DeleteObject deletes an object from S3
func (c *Client) DeleteObject(ctx context.Context, bucket, key string) error {
	_, err := c.s3Client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	return err
}

// GetPublicURL returns the public URL for an object
func (c *Client) GetPublicURL(bucket, objectKey string) string {
	scheme := "http"
	if c.useSSL {
		scheme = "https"
	}
	base := strings.TrimRight(c.endpoint, "/")
	// If endpoint already includes scheme (e.g. Cloudflare R2: https://<account>.r2.cloudflarestorage.com),
	// do NOT prepend scheme again.
	if base != "" && !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = fmt.Sprintf("%s://%s", scheme, base)
	}
	return fmt.Sprintf("%s/%s/%s", base, bucket, strings.TrimLeft(objectKey, "/"))
}

// GetMediaBucket returns the media bucket name
func (c *Client) GetMediaBucket() string {
	return c.mediaBucket
}

// getMediaType determines the media type from filename/content type.
// Thumbnails are uploaded as images but stored under chat/thumbnails.
func getMediaType(filename, contentType string) MediaType {
	name := strings.ToLower(strings.TrimSpace(filename))
	if strings.HasPrefix(contentType, "image/") {
		if strings.HasPrefix(name, "thumb_") ||
			strings.Contains(name, ".thumb.") ||
			strings.Contains(name, "_thumb.") {
			return MediaTypeThumbnail
		}
		return MediaTypeImage
	}
	switch {
	case strings.HasPrefix(contentType, "video/"):
		return MediaTypeVideo
	case strings.HasPrefix(contentType, "audio/"):
		return MediaTypeAudio
	default:
		return MediaTypeFile
	}
}

// getExtension derives file extension from filename or content type
func getExtension(filename, contentType string) string {
	if ext := filepath.Ext(filename); ext != "" {
		return ext
	}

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
	case strings.HasPrefix(contentType, "video/webm"):
		return ".webm"
	case strings.HasPrefix(contentType, "audio/mpeg"):
		return ".mp3"
	case strings.HasPrefix(contentType, "audio/wav"):
		return ".wav"
	case strings.HasPrefix(contentType, "application/pdf"):
		return ".pdf"
	default:
		return ""
	}
}

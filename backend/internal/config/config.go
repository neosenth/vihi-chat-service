package config

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

// Config holds the application configuration
type Config struct {
	Server      ServerConfig
	Database    DatabaseConfig
	Redis       RedisConfig
	S3          S3Config
	Kafka       KafkaConfig // Optional - for future event streaming
	ChatService ChatServiceConfig
	UserService UserServiceConfig

	// Compatibility fields for chat service (direct access)
	Port           string
	DBURL          string
	RedisURL       string
	MinIOEndpoint  string
	MinIOPublicURL string
	MinIOAccessKey string
	MinIOSecretKey string
	PublicBaseURL  string
}

// ServerConfig holds server-related configuration
type ServerConfig struct {
	Port             int
	Host             string
	ReadTimeout      time.Duration
	WriteTimeout     time.Duration
	ShutdownTimeout  time.Duration
	EnableReflection bool
}

// DatabaseConfig holds database-related configuration
type DatabaseConfig struct {
	URL             string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
}

// RedisConfig holds Redis-related configuration
type RedisConfig struct {
	Addr             string
	Mode             string
	MasterName       string
	SentinelAddrs    []string
	Password         string
	SentinelPassword string
	DB               int
	KeyPrefix        string
}

// S3Config holds S3/MinIO-related configuration for chat media
type S3Config struct {
	Endpoint        string
	Region          string
	AccessKeyID     string
	SecretAccessKey string
	MediaBucket     string // chat-media bucket for images, videos, documents
	ThumbnailBucket string // chat-thumbnails bucket for video/image thumbnails
	UsePathStyle    bool   // Required for MinIO (path-style addressing)
	UploadExpiry    time.Duration
	MultipartSize   int64
}

// KafkaConfig holds Kafka-related configuration
type KafkaConfig struct {
	Brokers         []string
	ProcessingTopic string
	StatusTopic     string
	WriteTimeout    time.Duration
	RequiredAcks    int
}

// ChatServiceConfig holds chat service-specific configuration
type ChatServiceConfig struct {
	MaxMediaSize     int64 // Max size for images, videos, documents
	MaxThumbnailSize int64
	MaxImageSize     int64
	MaxVideoSize     int64
	MaxDocumentSize  int64
	DefaultPageSize  int
	MaxPageSize      int
	MessageBatchSize int // For real-time message batching
}

// UserServiceConfig holds User Service client configuration
type UserServiceConfig struct {
	URL      string
	Timeout  time.Duration
	CacheTTL time.Duration
}

type Conversation struct {
	ID           string    `db:"id"`
	Type         int32     `db:"type"`
	Participants []string  `db:"participants" json:",omitempty"`
	LastMessage  string    `db:"last_message"`
	UnreadCount  int32     `db:"unread_count"`
	CreatedAt    time.Time `db:"created_at"`
	UpdatedAt    time.Time `db:"updated_at"`
}

type Message struct {
	ID             string    `db:"id"`
	ConversationID string    `db:"conversation_id"`
	SenderID       string    `db:"sender_id"`
	Content        string    `db:"content"`
	MessageType    int32     `db:"message_type"`
	MediaURL       string    `db:"media_url"`
	MediaThumbnail string    `db:"media_thumbnail"`
	ReplyToID      string    `db:"reply_to_id"`
	IsDeleted      bool      `db:"is_deleted"`
	CreatedAt      time.Time `db:"created_at"`
	UpdatedAt      time.Time `db:"updated_at"`
	ReadBy         []string  `db:"read_by" json:",omitempty"`
}

type UserLastSeen struct {
	UserID   string    `db:"user_id"`
	LastSeen time.Time `db:"last_seen"`
	IsOnline bool      `db:"is_online"`
}

type Location struct {
	ID        string    `db:"id"`
	Name      string    `db:"name"`
	Country   string    `db:"country"`
	State     string    `db:"state"`
	City      string    `db:"city"`
	Latitude  *float64  `db:"latitude"`  // Using pointer for nullable
	Longitude *float64  `db:"longitude"` // Using pointer for nullable
	Timezone  string    `db:"timezone"`
	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`
}

type User struct {
	ID         string     `db:"id"`
	Username   string     `db:"username"`
	AvatarURL  string     `db:"avatar_url"`
	IsOnline   bool       `db:"is_online"`
	LastSeenAt *time.Time `db:"last_seen_at"`
	LocationID *string    `db:"location_id"`                 // Reference to locations table
	Location   *Location  `db:"-" json:"location,omitempty"` // Joined location data
	CreatedAt  time.Time  `db:"created_at"`
	UpdatedAt  time.Time  `db:"updated_at"`
}

// Load loads configuration from environment variables
func Load() *Config {
	cfg, err := loadConfig()
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}
	return cfg
}

func loadConfig() (*Config, error) {
	// Load .env file if it exists
	// Try multiple locations in order of likelihood
	envPaths := []string{
		".env", // Current working directory (most common when running from backend/)
	}

	// Get current working directory and try paths relative to it
	if wd, err := os.Getwd(); err == nil {
		// Add absolute path to .env in current directory
		envPaths = append(envPaths, filepath.Join(wd, ".env"))

		// If we're in a subdirectory, try going up to find backend/.env
		// Walk up the directory tree to find backend/.env
		current := wd
		for i := 0; i < 5; i++ { // Limit to 5 levels up
			// Check if we're in backend directory
			if filepath.Base(current) == "backend" {
				envPaths = append(envPaths, filepath.Join(current, ".env"))
			}
			// Check for backend/.env at this level
			backendEnv := filepath.Join(current, "backend", ".env")
			envPaths = append(envPaths, backendEnv)
			// Go up one level
			parent := filepath.Dir(current)
			if parent == current {
				break // Reached root
			}
			current = parent
		}

		// Also try relative paths
		envPaths = append(envPaths, "../.env", "../../.env", "../../../.env")
	}

	var envLoaded bool
	var loadedPath string
	for _, path := range envPaths {
		// Clean the path to handle any issues
		path = filepath.Clean(path)
		if info, err := os.Stat(path); err == nil && !info.IsDir() {
			if err := godotenv.Load(path); err == nil {
				loadedPath = path
				envLoaded = true
				break
			} else {
				// Log the error for debugging
				log.Printf("Failed to load .env from %s: %v", path, err)
			}
		}
	}
	if envLoaded {
		log.Printf("✅ Loaded .env file from: %s", loadedPath)
	} else {
		log.Println("⚠️ No .env file found, relying on environment variables")
		// Show first few paths that were searched
		maxShow := 5
		if len(envPaths) < maxShow {
			maxShow = len(envPaths)
		}
		log.Printf("   Searched in: %v", envPaths[:maxShow])
	}

	cfg := &Config{
		Server: ServerConfig{
			Port:             getEnvInt("SERVER_PORT", 8002),
			Host:             getEnv("SERVER_HOST", "0.0.0.0"),
			ReadTimeout:      getEnvDuration("SERVER_READ_TIMEOUT", 30*time.Second),
			WriteTimeout:     getEnvDuration("SERVER_WRITE_TIMEOUT", 30*time.Second),
			ShutdownTimeout:  getEnvDuration("SERVER_SHUTDOWN_TIMEOUT", 15*time.Second),
			EnableReflection: getEnvBool("SERVER_ENABLE_REFLECTION", true),
		},
		Database: DatabaseConfig{
			URL:             getDatabaseURL(),
			MaxOpenConns:    getEnvInt("DB_MAX_OPEN_CONNS", 25),
			MaxIdleConns:    getEnvInt("DB_MAX_IDLE_CONNS", 25),
			ConnMaxLifetime: getEnvDuration("DB_CONN_MAX_LIFETIME", 5*time.Minute),
		},
		Redis: RedisConfig{
			Addr:             getEnv("REDIS_ADDR", "localhost:6379"),
			Mode:             getEnv("REDIS_MODE", "standalone"),
			MasterName:       getEnv("REDIS_MASTER_NAME", "mymaster"),
			SentinelAddrs:    getEnvSlice("REDIS_SENTINEL_ADDRS", nil),
			Password:         getEnv("REDIS_PASSWORD", ""),
			SentinelPassword: getEnv("REDIS_SENTINEL_PASSWORD", ""),
			DB:               getEnvInt("REDIS_DB", 0),
			KeyPrefix:        getEnv("REDIS_KEY_PREFIX", "chat-service"),
		},
		S3: S3Config{
			Endpoint:        getEnv("S3_ENDPOINT", "localhost:9000"),
			Region:          getEnv("S3_REGION", "us-east-1"),
			AccessKeyID:     getEnv("S3_ACCESS_KEY_ID", "minioadmin"),
			SecretAccessKey: getEnv("S3_SECRET_ACCESS_KEY", "minioadmin"),
			MediaBucket:     getEnv("S3_MEDIA_BUCKET", "chat-media"),
			ThumbnailBucket: getEnv("S3_THUMBNAIL_BUCKET", "chat-thumbnails"),
			UsePathStyle:    getEnvBool("S3_USE_PATH_STYLE", true), // Required for MinIO
			UploadExpiry:    getEnvDuration("S3_UPLOAD_EXPIRY", 15*time.Minute),
			MultipartSize:   getEnvInt64("S3_MULTIPART_SIZE", 100*1024*1024),
		},
		Kafka: KafkaConfig{
			Brokers:         getEnvSlice("KAFKA_BROKERS", []string{"localhost:9092"}),
			ProcessingTopic: getEnv("KAFKA_PROCESSING_TOPIC", "video-processing"),
			StatusTopic:     getEnv("KAFKA_STATUS_TOPIC", "video-status"),
			WriteTimeout:    getEnvDuration("KAFKA_WRITE_TIMEOUT", 10*time.Second),
			RequiredAcks:    getEnvInt("KAFKA_REQUIRED_ACKS", -1),
		},
		ChatService: ChatServiceConfig{
			MaxMediaSize:     getEnvInt64("MAX_MEDIA_SIZE", 100*1024*1024),   // 100MB default
			MaxThumbnailSize: getEnvInt64("MAX_THUMBNAIL_SIZE", 5*1024*1024), // 5MB
			MaxImageSize:     getEnvInt64("MAX_IMAGE_SIZE", 20*1024*1024),    // 20MB
			MaxVideoSize:     getEnvInt64("MAX_VIDEO_SIZE", 100*1024*1024),   // 100MB
			MaxDocumentSize:  getEnvInt64("MAX_DOCUMENT_SIZE", 50*1024*1024), // 50MB
			DefaultPageSize:  getEnvInt("DEFAULT_PAGE_SIZE", 50),             // Messages per page
			MaxPageSize:      getEnvInt("MAX_PAGE_SIZE", 100),
			MessageBatchSize: getEnvInt("MESSAGE_BATCH_SIZE", 20), // For real-time batching
		},
		UserService: UserServiceConfig{
			URL:      getEnv("USER_SERVICE_URL", "http://localhost:8001"),
			Timeout:  getEnvDuration("USER_SERVICE_TIMEOUT", 5*time.Second),
			CacheTTL: getEnvDuration("USER_SERVICE_CACHE_TTL", 5*time.Minute),
		},
	}

	// Set compatibility fields for chat service (for backward compatibility)
	cfg.Port = fmt.Sprintf("%d", cfg.Server.Port)
	cfg.DBURL = cfg.Database.URL
	cfg.RedisURL = cfg.Redis.Addr
	// MinIO/S3 compatibility fields
	cfg.MinIOEndpoint = cfg.S3.Endpoint
	cfg.MinIOPublicURL = getEnv("MINIO_PUBLIC_URL", cfg.S3.Endpoint) // For Android emulator
	cfg.MinIOAccessKey = cfg.S3.AccessKeyID
	cfg.MinIOSecretKey = cfg.S3.SecretAccessKey
	cfg.PublicBaseURL = getEnv("PUBLIC_BASE_URL", fmt.Sprintf("http://localhost:%d", cfg.Server.Port))

	// Validate required configuration
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

// validate checks that required configuration values are set
func (c *Config) validate() error {
	// Database Configuration (required)
	if c.Database.URL == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if c.Database.MaxOpenConns <= 0 {
		return fmt.Errorf("DB_MAX_OPEN_CONNS must be positive")
	}
	if c.Database.MaxIdleConns <= 0 {
		return fmt.Errorf("DB_MAX_IDLE_CONNS must be positive")
	}

	// S3/MinIO Configuration (required for media uploads)
	if c.S3.AccessKeyID == "" {
		return fmt.Errorf("S3_ACCESS_KEY_ID is required")
	}
	if c.S3.SecretAccessKey == "" {
		return fmt.Errorf("S3_SECRET_ACCESS_KEY is required")
	}
	if c.S3.MediaBucket == "" {
		return fmt.Errorf("S3_MEDIA_BUCKET is required")
	}
	if c.S3.ThumbnailBucket == "" {
		return fmt.Errorf("S3_THUMBNAIL_BUCKET is required")
	}
	if c.S3.Endpoint == "" {
		return fmt.Errorf("S3_ENDPOINT is required")
	}

	// Server Configuration (required)
	if c.Server.Port < 1 || c.Server.Port > 65535 {
		return fmt.Errorf("SERVER_PORT must be between 1-65535, got %d", c.Server.Port)
	}
	if c.Server.Host == "" {
		return fmt.Errorf("SERVER_HOST is required")
	}

	// Chat Service Configuration
	if c.ChatService.MaxMediaSize <= 0 {
		return fmt.Errorf("MAX_MEDIA_SIZE must be positive")
	}
	if c.ChatService.MaxThumbnailSize <= 0 {
		return fmt.Errorf("MAX_THUMBNAIL_SIZE must be positive")
	}
	if c.ChatService.MaxImageSize <= 0 {
		return fmt.Errorf("MAX_IMAGE_SIZE must be positive")
	}
	if c.ChatService.MaxVideoSize <= 0 {
		return fmt.Errorf("MAX_VIDEO_SIZE must be positive")
	}
	if c.ChatService.MaxDocumentSize <= 0 {
		return fmt.Errorf("MAX_DOCUMENT_SIZE must be positive")
	}
	if c.ChatService.DefaultPageSize <= 0 {
		return fmt.Errorf("DEFAULT_PAGE_SIZE must be positive")
	}
	if c.ChatService.MaxPageSize <= 0 {
		return fmt.Errorf("MAX_PAGE_SIZE must be positive")
	}
	if c.ChatService.MaxPageSize < c.ChatService.DefaultPageSize {
		return fmt.Errorf("MAX_PAGE_SIZE must be >= DEFAULT_PAGE_SIZE")
	}
	if c.ChatService.MessageBatchSize <= 0 {
		return fmt.Errorf("MESSAGE_BATCH_SIZE must be positive")
	}

	// Redis Configuration (optional but recommended)
	if c.Redis.Mode == "sentinel" && len(c.Redis.SentinelAddrs) == 0 {
		return fmt.Errorf("REDIS_SENTINEL_ADDRS is required when REDIS_MODE=sentinel")
	}
	if c.Redis.Mode != "sentinel" && c.Redis.Mode != "" && c.Redis.Addr == "" {
		return fmt.Errorf("REDIS_ADDR is required when REDIS_MODE is set")
	}

	// Kafka Configuration (optional - for future event streaming)
	// Only validate if Kafka is explicitly configured
	if len(c.Kafka.Brokers) > 0 {
		if c.Kafka.ProcessingTopic == "" {
			return fmt.Errorf("KAFKA_PROCESSING_TOPIC is required when KAFKA_BROKERS is set")
		}
		if c.Kafka.StatusTopic == "" {
			return fmt.Errorf("KAFKA_STATUS_TOPIC is required when KAFKA_BROKERS is set")
		}
	}

	// User Service Configuration (optional - can be empty for standalone chat)
	// No validation needed as it's optional

	return nil
}

// GetDatabaseURL returns the PostgreSQL connection string
func (c *Config) GetDatabaseURL() string {
	return c.Database.URL
}

// GetRedisAddr returns the Redis address
func (c *Config) GetRedisAddr() string {
	return c.Redis.Addr
}

func getDatabaseURL() string {
	if url := os.Getenv("DATABASE_URL"); url != "" {
		return url
	}
	host := getEnv("DB_HOST", "localhost")
	port := getEnv("DB_PORT", "5432")
	user := getEnv("DB_USER", "vihi")
	password := getEnv("DB_PASSWORD", "vihi123")
	name := getEnv("DB_NAME", "vihi_chat")
	sslmode := getEnv("DB_SSLMODE", "disable")

	return fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=%s",
		user, password, host, port, name, sslmode)
}

// GetServerAddr returns the server address
func (c *Config) GetServerAddr() string {
	return fmt.Sprintf("%s:%d", c.Server.Host, c.Server.Port)
}

// Helper functions

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intVal, err := strconv.Atoi(value); err == nil {
			return intVal
		}
	}
	return defaultValue
}

func getEnvInt64(key string, defaultValue int64) int64 {
	if value := os.Getenv(key); value != "" {
		if intVal, err := strconv.ParseInt(value, 10, 64); err == nil {
			return intVal
		}
	}
	return defaultValue
}

func getEnvBool(key string, defaultValue bool) bool {
	if value := os.Getenv(key); value != "" {
		if boolVal, err := strconv.ParseBool(value); err == nil {
			return boolVal
		}
	}
	return defaultValue
}

func getEnvDuration(key string, defaultValue time.Duration) time.Duration {
	if value := os.Getenv(key); value != "" {
		if duration, err := time.ParseDuration(value); err == nil {
			return duration
		}
	}
	return defaultValue
}

func getEnvSlice(key string, defaultValue []string) []string {
	if value := os.Getenv(key); value != "" {
		return strings.Split(value, ",")
	}
	return defaultValue
}

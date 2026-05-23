package config

import (
	"fmt"
	"log"
	"os"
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
	NATS        NATSConfig
	Service     ServiceConfig
	UserService UserServiceConfig
}

// NATSConfig holds NATS configuration for publishing chat events
type NATSConfig struct {
	Servers           []string
	AuthToken         string
	SubjectChatEvents string
	SubjectUserEvents string
}

// ServerConfig holds server-related configuration
type ServerConfig struct {
	Port              int
	Host              string
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	ShutdownTimeout   time.Duration
	EnableReflection  bool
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
	HubChannel       string // Pub/Sub channel for hub events; if empty, set to KeyPrefix+":hub:events"
}

// S3Config holds S3/MinIO-related configuration
type S3Config struct {
	Endpoint        string
	Region          string
	AccessKeyID     string
	SecretAccessKey string
	MediaBucket     string // Single bucket for all chat media (images, videos, files)
	UsePathStyle    bool
	UseSSL          bool
	UploadExpiry    time.Duration
}

// ServiceConfig holds service-specific configuration
type ServiceConfig struct {
	MaxMediaSize      int64
	DefaultPageSize   int
	MaxPageSize       int
	ServiceName       string          // Name of this service
	InternalEndpoints map[string]bool // Service-to-service only RPCs
	MediaAuthSecret   string          // Secret for signing media tokens (ALWAYS TOKEN)
	MediaCDNDomain    string          // Domain for media CDN (e.g. media.vihi.neosenth.com)
}

// UserServiceConfig holds user service client configuration
type UserServiceConfig struct {
	URL     string
	Timeout time.Duration
}

// Load loads configuration from environment variables
func Load() (*Config, error) {
	// Load .env file if it exists
	if err := godotenv.Load(); err != nil {
		log.Println("No .env file found, relying on environment variables")
	}

	cfg := &Config{
		Server: ServerConfig{
			Port:              getEnvInt("SERVER_PORT", 8004),
			Host:              getEnv("SERVER_HOST", "0.0.0.0"),
			ReadHeaderTimeout: getEnvDuration("SERVER_READ_HEADER_TIMEOUT", 30*time.Second),
			ReadTimeout:       getEnvDuration("SERVER_READ_TIMEOUT", 0),
			WriteTimeout:      getEnvDuration("SERVER_WRITE_TIMEOUT", 0),
			IdleTimeout:       getEnvDuration("SERVER_IDLE_TIMEOUT", 30*time.Minute),
			ShutdownTimeout:   getEnvDuration("SERVER_SHUTDOWN_TIMEOUT", 15*time.Second),
			EnableReflection:  getEnvBool("SERVER_ENABLE_REFLECTION", true),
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
			HubChannel:       getEnv("REDIS_HUB_CHANNEL", ""),
		},
		S3: S3Config{
			Endpoint:        getEnv("S3_ENDPOINT", "localhost:9000"),
			Region:          getEnv("S3_REGION", "us-east-1"),
			AccessKeyID:     getEnv("S3_ACCESS_KEY_ID", "minioadmin"),
			SecretAccessKey: getEnv("S3_SECRET_ACCESS_KEY", "minioadmin"),
			MediaBucket:     getEnv("S3_MEDIA_BUCKET", "chat-media"),
			UsePathStyle:    getEnvBool("S3_USE_PATH_STYLE", true),
			UseSSL:          getEnvBool("S3_USE_SSL", false),
			UploadExpiry:    getEnvDuration("S3_UPLOAD_EXPIRY", 24*time.Hour),
		},
		NATS: NATSConfig{
			Servers:           getEnvSlice("NATS_SERVERS", []string{"nats://localhost:4222"}),
			AuthToken:         getEnv("NATS_AUTH_TOKEN", ""),
			SubjectChatEvents: getEnv("NATS_SUBJECT_CHAT_EVENTS", "vihi.chat.events.v1"),
			SubjectUserEvents: getEnv("NATS_SUBJECT_USER_EVENTS", "vihi.user.events.v1"),
		},
		Service: ServiceConfig{
			MaxMediaSize:    getEnvInt64("MAX_MEDIA_SIZE", 100*1024*1024), // 100MB
			DefaultPageSize: getEnvInt("DEFAULT_PAGE_SIZE", 20),
			MaxPageSize:     getEnvInt("MAX_PAGE_SIZE", 100),
			ServiceName:     getEnv("SERVICE_NAME", "chat-service"),
			InternalEndpoints: map[string]bool{
				"/chat.v1.InternalChatService/GetOrCreateConversationInternal": true,
				"/chat.v1.InternalChatService/SendMessageInternal":             true,
				"/chat.v1.InternalChatService/ApplyWorkflowEventInternal":      true,
			},
			MediaAuthSecret: getEnv("MEDIA_CDN_AUTH_SECRET", ""),
			MediaCDNDomain:  getEnv("MEDIA_CDN_DOMAIN", ""),
		},
		UserService: UserServiceConfig{
			URL:     getEnv("USER_SERVICE_URL", "http://localhost:8001"),
			Timeout: getEnvDuration("USER_SERVICE_TIMEOUT", 5*time.Second),
		},
	}

	if cfg.Redis.HubChannel == "" {
		cfg.Redis.HubChannel = cfg.Redis.KeyPrefix + ":hub:events"
	}

	// Chat service exposes a long-lived bidi MessageStream endpoint, so body
	// read/write timeouts must stay disabled. A finite timeout here causes the
	// HTTP server to terminate active chat streams mid-session.
	if cfg.Server.ReadTimeout != 0 || cfg.Server.WriteTimeout != 0 {
		log.Printf(
			"Overriding SERVER_READ_TIMEOUT=%s and SERVER_WRITE_TIMEOUT=%s to 0 for streaming safety",
			cfg.Server.ReadTimeout,
			cfg.Server.WriteTimeout,
		)
		cfg.Server.ReadTimeout = 0
		cfg.Server.WriteTimeout = 0
	}

	// Validate required configuration
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

// validate checks that required configuration values are set
func (c *Config) validate() error {
	// Server Configuration
	if c.Server.Port < 1 || c.Server.Port > 65535 {
		return fmt.Errorf("SERVER_PORT must be between 1-65535, got %d", c.Server.Port)
	}
	if c.Server.Host == "" {
		return fmt.Errorf("SERVER_HOST is required")
	}

	// Database Configuration
	if c.Database.URL == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if c.Database.MaxOpenConns <= 0 {
		return fmt.Errorf("DB_MAX_OPEN_CONNS must be positive")
	}

	// Redis Configuration
	if c.Redis.Mode == "sentinel" && len(c.Redis.SentinelAddrs) == 0 {
		return fmt.Errorf("REDIS_SENTINEL_ADDRS is required when REDIS_MODE=sentinel")
	}
	if c.Redis.Mode != "sentinel" && c.Redis.Addr == "" {
		return fmt.Errorf("REDIS_ADDR is required")
	}

	// S3 Configuration
	if c.S3.AccessKeyID == "" {
		return fmt.Errorf("S3_ACCESS_KEY_ID is required")
	}
	if c.S3.SecretAccessKey == "" {
		return fmt.Errorf("S3_SECRET_ACCESS_KEY is required")
	}
	if c.S3.MediaBucket == "" {
		return fmt.Errorf("S3_MEDIA_BUCKET is required")
	}

	// Service Configuration
	if c.Service.MaxMediaSize <= 0 {
		return fmt.Errorf("MAX_MEDIA_SIZE must be positive")
	}
	if c.Service.DefaultPageSize <= 0 {
		return fmt.Errorf("DEFAULT_PAGE_SIZE must be positive")
	}
	if c.Service.MaxPageSize < c.Service.DefaultPageSize {
		return fmt.Errorf("MAX_PAGE_SIZE must be >= DEFAULT_PAGE_SIZE")
	}
	// Media CDN auth (ALWAYS TOKEN)
	if c.Service.MediaAuthSecret == "" {
		return fmt.Errorf("MEDIA_CDN_AUTH_SECRET is required")
	}
	if c.Service.MediaCDNDomain == "" {
		return fmt.Errorf("MEDIA_CDN_DOMAIN is required")
	}

	// User Service Configuration
	if c.UserService.URL == "" {
		return fmt.Errorf("USER_SERVICE_URL is required")
	}
	if c.UserService.Timeout <= 0 {
		return fmt.Errorf("USER_SERVICE_TIMEOUT must be positive")
	}

	return nil
}

// GetServerAddr returns the server address
func (c *Config) GetServerAddr() string {
	return fmt.Sprintf("%s:%d", c.Server.Host, c.Server.Port)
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

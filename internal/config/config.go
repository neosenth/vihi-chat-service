package config

import (
	"os"
)

type Config struct {
	Port           string
	DBURL          string
	RedisURL       string
	MinIOEndpoint  string // Internal endpoint for backend to connect
	MinIOPublicURL string // Public URL for presigned URLs (for Android emulators)
	MinIOAccessKey string
	MinIOSecretKey string
	PublicBaseURL  string // Public base URL for API links returned to clients (e.g. http://192.168.1.50:8080)
}

func Load() *Config {
	minIOEndpoint := getEnv("MINIO_ENDPOINT", "localhost:9000")
	// MinIOPublicURL defaults to 10.0.2.2:9000 for Android emulators
	// For iOS/web, use localhost:9000
	// For physical devices, use your machine's IP (e.g., 192.168.1.100:9000)
	minIOPublicURL := getEnv("MINIO_PUBLIC_URL", "10.0.2.2:9000")

	return &Config{
		Port:           getEnv("PORT", "8080"),
		DBURL:          getEnv("DATABASE_URL", "postgres://vihi:vihi123@localhost:5432/vihi_chat?sslmode=disable"),
		RedisURL:       getEnv("REDIS_URL", "localhost:6379"),
		MinIOEndpoint:  minIOEndpoint,
		MinIOPublicURL: minIOPublicURL,
		MinIOAccessKey: getEnv("MINIO_ACCESS_KEY", "minioadmin"),
		MinIOSecretKey: getEnv("MINIO_SECRET_KEY", "minioadmin"),
		PublicBaseURL:  getEnv("PUBLIC_BASE_URL", ""),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

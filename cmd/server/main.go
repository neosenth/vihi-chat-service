package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/grpcreflect"
	"github.com/redis/go-redis/v9"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"

	"git.xsenth.com/neosenth/vihi-chat-service/internal/accountdeletion"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/client"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/config"
	handler "git.xsenth.com/neosenth/vihi-chat-service/internal/handler/v1"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/service"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/streaming"
	natspkg "git.xsenth.com/neosenth/vihi-chat-service/pkg/nats"
	"git.xsenth.com/neosenth/vihi-chat-service/pkg/s3"

	chatv1connect "git.xsenth.com/neosenth/vihi-gen-go/chat/v1/chatv1connect"
)

func main() {
	// Initialize structured logger
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}

	logger.Info("Starting vihi-chat-service",
		"port", cfg.Server.Port,
		"host", cfg.Server.Host,
	)

	// Initialize user service client
	userClient := client.NewUserClient(client.UserClientConfig{
		BaseURL:     cfg.UserService.URL,
		Timeout:     cfg.UserService.Timeout,
		ServiceName: cfg.Service.ServiceName,
	})
	logger.Info("Initialized user service client", "url", cfg.UserService.URL)

	// Initialize repository (handles DB connection and migrations)
	repo := repository.New(cfg, userClient)
	defer repo.Close()
	logger.Info("Connected to database")

	// Initialize Redis client
	var redisClient *redis.Client
	if cfg.Redis.Mode == "sentinel" {
		failoverOpts := &redis.FailoverOptions{
			MasterName:    cfg.Redis.MasterName,
			SentinelAddrs: cfg.Redis.SentinelAddrs,
			Password:      cfg.Redis.Password,
			DB:            cfg.Redis.DB,
		}
		if cfg.Redis.SentinelPassword != "" {
			failoverOpts.SentinelPassword = cfg.Redis.SentinelPassword
		}
		redisClient = redis.NewFailoverClient(failoverOpts)
		logger.Info("Initialized Redis client in sentinel mode",
			"master", cfg.Redis.MasterName,
			"sentinels", cfg.Redis.SentinelAddrs)
	} else {
		redisClient = redis.NewClient(&redis.Options{
			Addr:     cfg.GetRedisAddr(),
			Password: cfg.Redis.Password,
			DB:       cfg.Redis.DB,
		})
		logger.Info("Initialized Redis client in standalone mode", "addr", cfg.GetRedisAddr())
	}
	defer redisClient.Close()

	// Verify Redis connection
	if err := redisClient.Ping(context.Background()).Err(); err != nil {
		logger.Warn("Failed to connect to Redis, continuing without caching", "error", err)
	} else {
		logger.Info("Connected to Redis")
	}

	// Initialize S3 client
	s3Client, err := s3.NewClient(s3.ClientConfig{
		Endpoint:        cfg.S3.Endpoint,
		Region:          cfg.S3.Region,
		AccessKeyID:     cfg.S3.AccessKeyID,
		SecretAccessKey: cfg.S3.SecretAccessKey,
		MediaBucket:     cfg.S3.MediaBucket,
		UsePathStyle:    cfg.S3.UsePathStyle,
		UseSSL:          cfg.S3.UseSSL,
		UploadExpiry:    cfg.S3.UploadExpiry,
	})
	if err != nil {
		log.Fatalf("Failed to initialize S3 client: %v", err)
	}
	logger.Info("Initialized S3 client")

	// Ensure S3 bucket exists
	if err := s3Client.EnsureBucket(context.Background()); err != nil {
		logger.Warn("Failed to ensure S3 buckets", "error", err)
	}

	// Initialize service with dependencies
	chatService := service.New(service.ChatServiceConfig{
		Repo:     repo,
		S3Client: s3Client,
		Redis:    redisClient,
		Config:   cfg,
	})

	// Optional NATS publisher for chat.events (notification service and others)
	var chatPublisher *natspkg.Publisher
	if len(cfg.NATS.Servers) > 0 && cfg.NATS.SubjectChatEvents != "" {
		var errNATS error
		chatPublisher, errNATS = natspkg.NewPublisher(cfg.NATS.Servers, cfg.NATS.AuthToken, cfg.NATS.SubjectChatEvents)
		if errNATS != nil {
			logger.Warn("NATS chat publisher disabled", "error", errNATS)
		} else {
			defer chatPublisher.Close()
			logger.Info("NATS chat publisher enabled", "subject", cfg.NATS.SubjectChatEvents)
		}
	}

	// Hub and Redis Pub/Sub bridge for multi-replica streaming
	hub := streaming.NewHub()
	hubBridge := streaming.NewHubBridge(redisClient, hub, cfg.Redis.HubChannel)
	bridgeCtx, bridgeCancel := context.WithCancel(context.Background())
	defer bridgeCancel()
	go hubBridge.Run(bridgeCtx)
	logger.Info("Hub bridge started", "channel", cfg.Redis.HubChannel)

	// Initialize handler
	chatHandler := handler.NewChatHandler(cfg, repo, chatService, chatPublisher, hub, hubBridge)
	internalChatHandler := handler.NewInternalChatHandler(chatHandler)
	deletionWorkerCtx, deletionWorkerCancel := context.WithCancel(context.Background())
	defer deletionWorkerCancel()
	deletionWorker := accountdeletion.NewWorker(repo, cfg.NATS.Servers, cfg.NATS.AuthToken, cfg.NATS.SubjectUserEvents)
	if err := deletionWorker.Start(deletionWorkerCtx); err != nil {
		logger.Warn("Account deletion worker disabled", "error", err)
	} else {
		defer deletionWorker.Stop()
		logger.Info("Account deletion worker started")
	}

	// Create interceptors
	interceptors := connect.WithInterceptors(
		middleware.NewAuthInterceptor(cfg),
	)

	// Create HTTP mux
	mux := http.NewServeMux()

	// Register chat service
	path, httpHandler := chatv1connect.NewChatServiceHandler(chatHandler, interceptors)
	mux.Handle(path, httpHandler)

	// Register internal chat service (service-to-service)
	internalPath, internalHandler := chatv1connect.NewInternalChatServiceHandler(internalChatHandler, interceptors)
	mux.Handle(internalPath, internalHandler)

	// Register gRPC reflection
	reflector := grpcreflect.NewStaticReflector(
		chatv1connect.ChatServiceName,
		chatv1connect.InternalChatServiceName,
	)

	// Enable reflection if enabled
	if cfg.Server.EnableReflection {
		mux.Handle(grpcreflect.NewHandlerV1(reflector))
		mux.Handle(grpcreflect.NewHandlerV1Alpha(reflector))
		logger.Info("gRPC reflection enabled")
	}

	// Health check endpoint (for k8s probes)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	// Ready check endpoint (for k8s probes)
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		checks := []readinessCheck{
			readyCheck("database", func() error {
				ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
				defer cancel()
				return repo.Ping(ctx)
			}),
			readyCheck("redis", func() error {
				ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
				defer cancel()
				return redisClient.Ping(ctx).Err()
			}),
		}
		writeReadiness(w, checks)
	})

	// Create HTTP server with explicit streaming-safe timeouts.
	// ReadTimeout/WriteTimeout remain disabled so bidi streams such as
	// MessageStream can stay open indefinitely while the app is foregrounded.
	server := &http.Server{
		Addr:              cfg.GetServerAddr(),
		Handler:           h2c.NewHandler(corsMiddleware(mux), &http2.Server{}),
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout,
		ReadTimeout:       cfg.Server.ReadTimeout,
		WriteTimeout:      cfg.Server.WriteTimeout,
		IdleTimeout:       cfg.Server.IdleTimeout,
	}

	// Start server in goroutine
	go func() {
		logger.Info("Server listening", "addr", cfg.GetServerAddr())
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Failed to start server: %v", err)
		}
	}()

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("Shutting down server...")

	// Graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		logger.Error("Server forced to shutdown", "error", err)
	}

	logger.Info("Server stopped")
}

// corsMiddleware adds CORS headers to responses
func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-User-ID, Connect-Protocol-Version")
		w.Header().Set("Access-Control-Expose-Headers", "Content-Type")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}

type readinessCheck struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail,omitempty"`
}

type readinessResponse struct {
	Status string           `json:"status"`
	Checks []readinessCheck `json:"checks"`
}

func readyCheck(name string, fn func() error) readinessCheck {
	if err := fn(); err != nil {
		return readinessCheck{Name: name, Status: "fail", Detail: err.Error()}
	}
	return readinessCheck{Name: name, Status: "ok"}
}

func checkHTTPDependency(ctx context.Context, baseURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/health", nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}

func writeReadiness(w http.ResponseWriter, checks []readinessCheck) {
	status := http.StatusOK
	body := readinessResponse{Status: "ok", Checks: checks}
	for _, check := range checks {
		if check.Status != "ok" {
			status = http.StatusServiceUnavailable
			body.Status = "fail"
			break
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

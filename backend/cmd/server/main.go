package main

import (
	"net/http"
	"os"

	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/config"
	handler "git.xsenth.com/neosenth/vihi-chat-service/backend/internal/handler/v1"

	// ✅ CORRECT IMPORT PATHS (after buf generate)
	chatv1connect "git.xsenth.com/neosenth/vihi-gen-go/chat/v1/chatv1connect"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

// CORS middleware
func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-User-ID")
		w.Header().Set("Access-Control-Expose-Headers", "Content-Type")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}

func main() {
	cfg := config.Load()

	// Logger
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnix
	log.Logger = zerolog.New(zerolog.ConsoleWriter{Out: os.Stdout}).With().Timestamp().Logger()

	mux := http.NewServeMux()

	// ✅ CORRECT Handler Registration
	chatHandler := handler.NewChatHandler(cfg)
	path, httpHandler := chatv1connect.NewChatServiceHandler(chatHandler)
	mux.Handle(path, corsMiddleware(httpHandler))

	// Simple REST endpoints
	mux.HandleFunc("/api/users/search", handler.SearchUsersHandler)
	mux.HandleFunc("/api/users/register", handler.RegisterUserHandler)
	mux.HandleFunc("/api/health", handler.HealthCheckHandler)

	// Direct media upload endpoint (bypasses presigned URL signature issues)
	mux.HandleFunc("/api/media/upload", handler.DirectMediaUploadHandler(cfg))
	// Stream media via backend (Range support for video)
	mux.HandleFunc("/api/media/", handler.MediaProxyHandler(cfg))
	// Stream thumbnails via backend
	mux.HandleFunc("/api/thumbnails/", handler.ThumbnailProxyHandler(cfg))

	log.Info().Msgf("🚀 Server starting on http://localhost:%s", cfg.Port)
	// Enable h2c (HTTP/2 cleartext) so ConnectRPC bidi streaming works from Flutter.
	// This allows HTTP/2 prior-knowledge clients (like connectrpc/http2.dart) on http://.
	h2s := &http2.Server{}
	h := h2c.NewHandler(corsMiddleware(mux), h2s)
	log.Fatal().Err(http.ListenAndServe(":"+cfg.Port, h)).Msg("💥 Server failed")
}


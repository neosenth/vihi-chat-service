package v1

import (
	"context"
	"encoding/json"
	"net/http"
	"os"

	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/config"
	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/repository"
)

var userRepo *repository.ChatRepository

func initUserRepo() {
	if userRepo == nil {
		cfg := config.Load()
		userRepo = repository.New(cfg)
	}
}

func init() {
	initUserRepo()
}

// RegisterUserHandler handles user registration
func RegisterUserHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		UserID   string `json:"user_id"`
		Username string `json:"username"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	if req.UserID == "" || req.Username == "" {
		http.Error(w, "user_id and username are required", http.StatusBadRequest)
		return
	}

	ctx := context.Background()
	err := userRepo.CreateOrUpdateUser(ctx, req.UserID, req.Username)
	if err != nil {
		_, _ = os.Stderr.WriteString("Error creating user: " + err.Error() + "\n")
		http.Error(w, "Failed to create user", http.StatusInternalServerError)
		return
	}

	response := map[string]interface{}{
		"success":  true,
		"user_id":  req.UserID,
		"username": req.Username,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

// HealthCheckHandler handles health check requests
func HealthCheckHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	ctx := context.Background()
	// Test database connection
	_, err := userRepo.SearchUsers(ctx, "", 1, "")
	if err != nil {
		http.Error(w, "Database connection failed", http.StatusServiceUnavailable)
		return
	}

	response := map[string]interface{}{
		"status":   "healthy",
		"database": "connected",
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

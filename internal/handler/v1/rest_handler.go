package v1

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/rs/zerolog/log"
)

// SearchUsersHTTP handles users search via simple HTTP GET
// Route: GET /api/users/search?q=query&limit=20
func (h *ChatHandler) SearchUsersHTTP(w http.ResponseWriter, r *http.Request) {
	// Handle CORS
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-User-ID")

	if r.Method == "OPTIONS" {
		w.WriteHeader(http.StatusOK)
		return
	}

	query := r.URL.Query().Get("q")
	limitStr := r.URL.Query().Get("limit")
	limit := 20
	if limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
			limit = l
		}
	}

	userID := r.Header.Get("X-User-ID")
	if userID == "" {
		userID = "user123" // Default fallback
	}

	rows, err := h.repo.SearchUsers(r.Context(), query, int32(limit), userID)
	if err != nil {
		log.Error().Err(err).Str("query", query).Msg("SearchUsersHTTP failed")
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"users": rows,
	})
}

type RegisterUserRequest struct {
	UserID   string `json:"user_id"`
	Username string `json:"username"`
}

// RegisterUserHTTP handles user registration
// Route: POST /api/users/register
func (h *ChatHandler) RegisterUserHTTP(w http.ResponseWriter, r *http.Request) {
	// Handle CORS
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

	if r.Method == "OPTIONS" {
		w.WriteHeader(http.StatusOK)
		return
	}

	if r.Method != "POST" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req RegisterUserRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	if req.UserID == "" || req.Username == "" {
		http.Error(w, "user_id and username are required", http.StatusBadRequest)
		return
	}

	if err := h.repo.CreateOrUpdateUser(r.Context(), req.UserID, req.Username); err != nil {
		log.Error().Err(err).Str("user_id", req.UserID).Msg("RegisterUserHTTP failed")
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{
		"success": true,
	})
}

// HealthCheckHTTP handles health checks
// Route: GET /api/health
func (h *ChatHandler) HealthCheckHTTP(w http.ResponseWriter, r *http.Request) {
	// Handle CORS
	w.Header().Set("Access-Control-Allow-Origin", "*")
	if r.Method == "OPTIONS" {
		w.WriteHeader(http.StatusOK)
		return
	}

	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}

package v1

import (
	"context"
	"encoding/json"
	"net/http"
	"os"

	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/config"
	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/repository"
)

var searchRepo *repository.ChatRepository

func initSearchRepo() {
	if searchRepo == nil {
		cfg := config.Load()
		searchRepo = repository.New(cfg)
	}
}

func init() {
	initSearchRepo()
}

// SearchUsersHandler handles user search via simple HTTP endpoint
func SearchUsersHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Query string `json:"query"`
		Limit int32  `json:"limit"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	if req.Limit == 0 {
		req.Limit = 20
	}

	// Get current user ID from header (exclude from search results)
	currentUserID := r.Header.Get("X-User-ID")
	if currentUserID == "" {
		currentUserID = "user123" // Default fallback
	}

	// Query real users from database
	ctx := context.Background()
	users, err := searchRepo.SearchUsers(ctx, req.Query, req.Limit, currentUserID)
	if err != nil {
		// Log error but return empty results instead of failing
		_, _ = os.Stderr.WriteString("Error searching users: " + err.Error() + "\n")
		users = []map[string]interface{}{}
	}

	response := map[string]interface{}{
		"users": users,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

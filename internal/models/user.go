package models

import "time"

// User represents a chat user
type User struct {
	ID         string
	Username   string
	AvatarURL  string
	IsOnline   bool
	LastSeenAt time.Time
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// UserSummary is a lightweight user representation for embedding in messages
type UserSummary struct {
	ID          string
	Username    string
	DisplayName string
	AvatarURL   string
	IsVerified  bool
}

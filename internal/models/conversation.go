package models

import "time"

// Conversation represents a chat conversation between users
type Conversation struct {
	ID           string
	Type         ConversationType
	Participants []Participant
	LastMessage  *Message
	UnreadCount  int32
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// ConversationType defines the type of conversation
type ConversationType string

const (
	ConversationTypeDirect ConversationType = "DIRECT"
	ConversationTypeGroup  ConversationType = "GROUP"
)

// Participant represents a user in a conversation
type Participant struct {
	UserID     string
	Username   string
	AvatarURL  string
	LastReadAt time.Time
	IsMuted    bool
}

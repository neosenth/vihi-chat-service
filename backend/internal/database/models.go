package database

import (
	"time"
)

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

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

type Location struct {
	ID        string    `db:"id"`
	Name      string    `db:"name"`
	Country   string    `db:"country"`
	State     string    `db:"state"`
	City      string    `db:"city"`
	Latitude  *float64  `db:"latitude"`  // Using pointer for nullable
	Longitude *float64  `db:"longitude"` // Using pointer for nullable
	Timezone  string    `db:"timezone"`
	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`
}

type User struct {
	ID         string     `db:"id"`
	Username   string     `db:"username"`
	AvatarURL  string     `db:"avatar_url"`
	IsOnline   bool       `db:"is_online"`
	LastSeenAt *time.Time `db:"last_seen_at"`
	LocationID *string    `db:"location_id"`                 // Reference to locations table
	Location   *Location  `db:"-" json:"location,omitempty"` // Joined location data
	CreatedAt  time.Time  `db:"created_at"`
	UpdatedAt  time.Time  `db:"updated_at"`
}

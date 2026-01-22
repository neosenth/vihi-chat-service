package models

import "time"

// Message represents a chat message
type Message struct {
	ID                string
	ConversationID    string
	SenderID          string
	Sender            *UserSummary
	Content           string
	MessageType       MessageType
	MediaURL          string
	MediaThumbnailURL string
	MediaMetadata     map[string]string
	Location          *Location
	Document          *Document
	VideoShareID      string
	ReplyToID         string
	ReplyTo           *Message
	IsDeleted         bool
	ReadBy            []string
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// MessageType defines the type of message content
type MessageType string

const (
	MessageTypeUnspecified MessageType = "MESSAGE_TYPE_UNSPECIFIED"
	MessageTypeText        MessageType = "MESSAGE_TYPE_TEXT"
	MessageTypeImage       MessageType = "MESSAGE_TYPE_IMAGE"
	MessageTypeVideo       MessageType = "MESSAGE_TYPE_VIDEO"
	MessageTypeVideoShare  MessageType = "MESSAGE_TYPE_VIDEO_SHARE"
	MessageTypeDocument    MessageType = "MESSAGE_TYPE_DOCUMENT"
	MessageTypeLocation    MessageType = "MESSAGE_TYPE_LOCATION"
)

// Location represents geographic coordinates
type Location struct {
	Latitude  float64
	Longitude float64
	PlaceName string
	Address   string
	MapURL    string
}

// Document represents document metadata
type Document struct {
	Filename     string
	MimeType     string
	FileSize     int64
	ThumbnailURL string
	PageCount    int32
}

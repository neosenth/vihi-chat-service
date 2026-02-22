package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

// CloudEvents 1.0 type/source for chat.events (future: vihi.chat.reaction.added, etc.)
const (
	ChatEventTypeMessageSent = "vihi.chat.message.sent"
	ChatEventSource          = "/services/chat-service"
)

// CloudEventEnvelope is CloudEvents v1.0 structure for chat.events
type CloudEventEnvelope struct {
	SpecVersion string          `json:"specversion"`
	Type        string          `json:"type"`
	Source      string          `json:"source"`
	ID          string          `json:"id"`
	Time        time.Time       `json:"time"`
	Data        json.RawMessage `json:"data"`
}

// Publisher publishes chat events to Kafka for notification service
type Publisher struct {
	writer *kafka.Writer
	topic  string
}

// ChatMessageEvent payload inside CloudEvent data for message-sent (future: reactions in separate types)
type ChatMessageEvent struct {
	MessageID         string `json:"message_id"`
	ConversationID    string `json:"conversation_id"`
	SenderID          string `json:"sender_id"`
	SenderDisplayName string `json:"sender_display_name,omitempty"`
	SenderUsername    string `json:"sender_username,omitempty"`
	SenderAvatarURL   string `json:"sender_avatar_url,omitempty"`
	RecipientID       string `json:"recipient_id"`
	Content           string `json:"content"`
	MessagePreview    string `json:"message_preview,omitempty"`
	ThumbnailURL      string `json:"thumbnail_url,omitempty"`
	MessageType       string `json:"message_type"`
	SmartType         string `json:"smart_message_type,omitempty"`
	SmartPayload      string `json:"smart_message_payload,omitempty"`
	JobID             string `json:"job_id,omitempty"`
	Timestamp         int64  `json:"timestamp"`
}

// NewPublisher creates a Kafka publisher for chat events
func NewPublisher(brokers []string, topic string) (*Publisher, error) {
	if len(brokers) == 0 || topic == "" {
		return nil, fmt.Errorf("kafka brokers and topic required")
	}
	return &Publisher{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafka.LeastBytes{},
			BatchTimeout: 10 * time.Millisecond,
		},
		topic: topic,
	}, nil
}

// PublishChatMessage publishes a message-sent event as CloudEvents (notification service routes by type)
func (p *Publisher) PublishChatMessage(ctx context.Context, evt ChatMessageEvent) error {
	evt.Timestamp = time.Now().UnixMilli()
	dataBytes, err := json.Marshal(evt)
	if err != nil {
		return fmt.Errorf("marshal chat message data: %w", err)
	}
	ce := CloudEventEnvelope{
		SpecVersion: "1.0",
		Type:        ChatEventTypeMessageSent,
		Source:      ChatEventSource,
		ID:          uuid.New().String(),
		Time:        time.Now(),
		Data:        dataBytes,
	}
	value, err := json.Marshal(ce)
	if err != nil {
		return fmt.Errorf("marshal CloudEvent: %w", err)
	}
	msg := kafka.Message{
		Key:   []byte(evt.RecipientID),
		Value: value,
	}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("publish chat message event: %w", err)
	}
	return nil
}

// Close closes the Kafka writer
func (p *Publisher) Close() error {
	return p.writer.Close()
}

package nats

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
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

// Publisher publishes chat events to NATS for notification service
type Publisher struct {
	nc      *nats.Conn
	js      nats.JetStreamContext
	subject string
}

// ChatMessageEvent payload inside CloudEvent data for message-sent (future: reactions in separate types)
type ChatMessageEvent struct {
	EventID              string `json:"event_id,omitempty"`
	AggregateKey         string `json:"aggregate_key,omitempty"`
	MessageID            string `json:"message_id"`
	ConversationID       string `json:"conversation_id"`
	WorkflowInstanceID   string `json:"workflow_instance_id,omitempty"`
	SmartProjectionKey   string `json:"smart_projection_key,omitempty"`
	SmartVersion         int64  `json:"smart_version,omitempty"`
	SenderID             string `json:"sender_id"`
	SenderDisplayName    string `json:"sender_display_name,omitempty"`
	SenderUsername       string `json:"sender_username,omitempty"`
	SenderAvatarURL      string `json:"sender_avatar_url,omitempty"`
	RecipientID          string `json:"recipient_id"`
	Content              string `json:"content"`
	MessagePreview       string `json:"message_preview,omitempty"`
	ThumbnailURL         string `json:"thumbnail_url,omitempty"`
	MessageType          string `json:"message_type"`
	SmartType            string `json:"smart_message_type,omitempty"`
	SmartPayload         string `json:"smart_message_payload,omitempty"`
	JobID                string `json:"job_id,omitempty"`
	NotificationEligible bool   `json:"notification_eligible,omitempty"`
	NotificationKind     string `json:"notification_kind,omitempty"`
	Timestamp            int64  `json:"timestamp"`
}

// NewPublisher creates a NATS publisher for chat events
func NewPublisher(servers []string, authToken, subject string) (*Publisher, error) {
	if len(servers) == 0 || subject == "" {
		return nil, fmt.Errorf("NATS server URL and subject required")
	}
	natsServers := strings.Join(servers, ",")
	if natsServers == "" {
		return nil, fmt.Errorf("NATS server URL is empty")
	}
	if strings.TrimSpace(authToken) == "" {
		return nil, fmt.Errorf("NATS auth token is empty")
	}
	nc, err := nats.Connect(natsServers, nats.Token(authToken), nats.Name("vihi-chat-service-publisher"))
	if err != nil {
		return nil, fmt.Errorf("connect NATS: %w", err)
	}
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("create JetStream context: %w", err)
	}
	return &Publisher{
		nc:      nc,
		js:      js,
		subject: subject,
	}, nil
}

// PublishChatMessage publishes a message-sent event as CloudEvents (notification service routes by type)
func (p *Publisher) PublishChatMessage(ctx context.Context, evt ChatMessageEvent) error {
	evt = decorateChatMessageEvent(evt)
	dataBytes, err := json.Marshal(evt)
	if err != nil {
		return fmt.Errorf("marshal chat message data: %w", err)
	}
	ts := time.UnixMilli(evt.Timestamp)
	ce := CloudEventEnvelope{
		SpecVersion: "1.0",
		Type:        ChatEventTypeMessageSent,
		Source:      ChatEventSource,
		ID:          evt.EventID,
		Time:        ts,
		Data:        dataBytes,
	}
	value, err := json.Marshal(ce)
	if err != nil {
		return fmt.Errorf("marshal CloudEvent: %w", err)
	}
	msg := &nats.Msg{
		Subject: p.subject,
		Data:    value,
		Header: nats.Header{
			"X-Message-Key": []string{evt.AggregateKey},
			"Nats-Msg-Id":   []string{evt.EventID},
		},
	}
	if _, err := p.js.PublishMsg(msg, nats.Context(ctx)); err != nil {
		return fmt.Errorf("publish chat message event: %w", err)
	}
	return nil
}

// Close closes the NATS connection
func (p *Publisher) Close() error {
	if p == nil || p.nc == nil {
		return nil
	}
	p.nc.Close()
	return nil
}

func decorateChatMessageEvent(evt ChatMessageEvent) ChatMessageEvent {
	evt.MessageID = strings.TrimSpace(evt.MessageID)
	evt.ConversationID = strings.TrimSpace(evt.ConversationID)
	evt.WorkflowInstanceID = strings.TrimSpace(evt.WorkflowInstanceID)
	evt.SmartProjectionKey = strings.TrimSpace(evt.SmartProjectionKey)
	evt.AggregateKey = strings.TrimSpace(evt.AggregateKey)
	evt.EventID = strings.TrimSpace(evt.EventID)

	if evt.Timestamp == 0 {
		evt.Timestamp = time.Now().UnixMilli()
	}
	if evt.EventID == "" {
		evt.EventID = evt.MessageID
		if recipientID := strings.TrimSpace(evt.RecipientID); recipientID != "" {
			evt.EventID = evt.MessageID + ":" + recipientID
		}
	}
	if evt.EventID == "" {
		evt.EventID = uuid.NewString()
	}
	if evt.AggregateKey == "" {
		evt.AggregateKey = smartAggregateKey(evt)
	}
	if evt.NotificationKind == "" {
		if evt.NotificationEligible {
			evt.NotificationKind = "smart_message"
		} else {
			evt.NotificationKind = "direct_message"
		}
	}
	return evt
}

func smartAggregateKey(evt ChatMessageEvent) string {
	if evt.SmartProjectionKey != "" {
		return "smart_projection:" + evt.SmartProjectionKey
	}
	if evt.WorkflowInstanceID != "" {
		return "workflow:" + evt.WorkflowInstanceID
	}
	return chatAggregateKey(evt.ConversationID)
}

func chatAggregateKey(conversationID string) string {
	if conversationID != "" {
		return "conversation:" + conversationID
	}
	return "conversation:unknown"
}

package nats

import "testing"

func TestDecorateChatMessageEventDerivesRecipientScopedEventID(t *testing.T) {
	evt := decorateChatMessageEvent(ChatMessageEvent{
		MessageID:            "msg-123",
		ConversationID:       "conv-456",
		RecipientID:          "user-789",
		NotificationEligible: true,
	})

	if evt.EventID != "msg-123:user-789" {
		t.Fatalf("unexpected event_id: %q", evt.EventID)
	}
	if evt.AggregateKey != "conversation:conv-456" {
		t.Fatalf("unexpected aggregate_key: %q", evt.AggregateKey)
	}
	if !evt.NotificationEligible {
		t.Fatalf("expected notification_eligible=true")
	}
	if evt.NotificationKind != "smart_message" {
		t.Fatalf("unexpected notification_kind: %q", evt.NotificationKind)
	}
}

func TestDecorateChatMessageEventMarksDirectMessagesAsNonNotificationEligible(t *testing.T) {
	evt := decorateChatMessageEvent(ChatMessageEvent{
		MessageID:      "msg-123",
		ConversationID: "conv-456",
		RecipientID:    "user-789",
	})

	if evt.EventID != "msg-123:user-789" {
		t.Fatalf("unexpected event_id: %q", evt.EventID)
	}
	if evt.NotificationEligible {
		t.Fatalf("expected notification_eligible=false")
	}
	if evt.NotificationKind != "direct_message" {
		t.Fatalf("unexpected notification_kind: %q", evt.NotificationKind)
	}
}

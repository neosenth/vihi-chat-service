package nats

import "testing"

func TestDecorateChatMessageEventDerivesRecipientScopedEventID(t *testing.T) {
	evt := decorateChatMessageEvent(ChatMessageEvent{
		MessageID:      "msg-123",
		ConversationID: "conv-456",
		RecipientID:    "user-789",
		AlertEligible:  true,
	})

	if evt.EventID != "msg-123:user-789" {
		t.Fatalf("unexpected event_id: %q", evt.EventID)
	}
	if evt.AggregateKey != "conversation:conv-456" {
		t.Fatalf("unexpected aggregate_key: %q", evt.AggregateKey)
	}
	if !evt.AlertEligible {
		t.Fatalf("expected alert_eligible=true")
	}
	if evt.AlertKind != "smart_message" {
		t.Fatalf("unexpected alert_kind: %q", evt.AlertKind)
	}
}

func TestDecorateChatMessageEventMarksDirectMessagesAsNonAlertEligible(t *testing.T) {
	evt := decorateChatMessageEvent(ChatMessageEvent{
		MessageID:      "msg-123",
		ConversationID: "conv-456",
		RecipientID:    "user-789",
	})

	if evt.EventID != "msg-123:user-789" {
		t.Fatalf("unexpected event_id: %q", evt.EventID)
	}
	if evt.AlertEligible {
		t.Fatalf("expected alert_eligible=false")
	}
	if evt.AlertKind != "direct_message" {
		t.Fatalf("unexpected alert_kind: %q", evt.AlertKind)
	}
}

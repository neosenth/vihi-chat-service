package repository

import (
	"database/sql"
	"testing"
	"time"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
)

func TestNormalizeConversationListScope(t *testing.T) {
	t.Parallel()

	if got := normalizeConversationListScope(
		chatv1.ConversationListScope_CONVERSATION_LIST_SCOPE_UNSPECIFIED,
	); got != chatv1.ConversationListScope_CONVERSATION_LIST_SCOPE_ALL {
		t.Fatalf("unspecified scope = %v, want ALL", got)
	}

	if got := normalizeConversationListScope(
		chatv1.ConversationListScope_CONVERSATION_LIST_SCOPE_GIGS,
	); got != chatv1.ConversationListScope_CONVERSATION_LIST_SCOPE_GIGS {
		t.Fatalf("gigs scope = %v, want GIGS", got)
	}

	if got := normalizeConversationListScope(chatv1.ConversationListScope(99)); got != chatv1.ConversationListScope_CONVERSATION_LIST_SCOPE_ALL {
		t.Fatalf("unknown scope = %v, want ALL", got)
	}
}

func TestHydrateConversationWorkflowSummarySkipsEmptyLiveState(t *testing.T) {
	t.Parallel()

	summary := hydrateConversationWorkflowSummary(
		0,
		3,
		2,
		sql.NullString{String: "GIG_WORKFLOW_STATE_IN_PROGRESS", Valid: true},
		true,
		sql.NullTime{Time: time.UnixMilli(1700000000000), Valid: true},
	)
	if summary != nil {
		t.Fatalf("summary = %#v, want nil", summary)
	}
}

func TestHydrateConversationWorkflowSummaryMapsTopStateAndTime(t *testing.T) {
	t.Parallel()

	updatedAt := time.UnixMilli(1700000000123)
	summary := hydrateConversationWorkflowSummary(
		2,
		1,
		1,
		sql.NullString{String: "GIG_WORKFLOW_STATE_COMPLETION_REQUESTED", Valid: true},
		true,
		sql.NullTime{Time: updatedAt, Valid: true},
	)
	if summary == nil {
		t.Fatal("summary = nil, want non-nil")
	}
	if summary.GetLiveWorkflowCount() != 2 {
		t.Fatalf("live count = %d, want 2", summary.GetLiveWorkflowCount())
	}
	if summary.GetOngoingWorkflowCount() != 1 {
		t.Fatalf("ongoing count = %d, want 1", summary.GetOngoingWorkflowCount())
	}
	if summary.GetAttentionWorkflowCount() != 1 {
		t.Fatalf("attention count = %d, want 1", summary.GetAttentionWorkflowCount())
	}
	if summary.GetTopWorkflowState() != gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_COMPLETION_REQUESTED {
		t.Fatalf("top state = %v, want COMPLETION_REQUESTED", summary.GetTopWorkflowState())
	}
	if !summary.GetTopRequiresAttention() {
		t.Fatal("top requires attention = false, want true")
	}
	if summary.GetTopUpdatedAt() != updatedAt.UnixMilli() {
		t.Fatalf("top updated at = %d, want %d", summary.GetTopUpdatedAt(), updatedAt.UnixMilli())
	}
}

func TestParseGigWorkflowStateDefaultsToUnspecified(t *testing.T) {
	t.Parallel()

	if got := parseGigWorkflowState("GIG_WORKFLOW_STATE_IN_PROGRESS"); got != gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_IN_PROGRESS {
		t.Fatalf("known state = %v, want IN_PROGRESS", got)
	}
	if got := parseGigWorkflowState("not-a-real-state"); got != gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_UNSPECIFIED {
		t.Fatalf("unknown state = %v, want UNSPECIFIED", got)
	}
}

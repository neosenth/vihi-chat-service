package repository

import (
	"database/sql"
	"fmt"
	"strings"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
)

const conversationListScopeGigs = int(chatv1.ConversationListScope_CONVERSATION_LIST_SCOPE_GIGS)

func normalizeConversationListScope(
	scope chatv1.ConversationListScope,
) chatv1.ConversationListScope {
	if scope == chatv1.ConversationListScope_CONVERSATION_LIST_SCOPE_GIGS {
		return scope
	}
	return chatv1.ConversationListScope_CONVERSATION_LIST_SCOPE_ALL
}

func parseGigWorkflowState(raw string) gigv1.GigWorkflowState {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_UNSPECIFIED
	}
	value, ok := gigv1.GigWorkflowState_value[trimmed]
	if !ok {
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_UNSPECIFIED
	}
	return gigv1.GigWorkflowState(value)
}

func hydrateConversationWorkflowSummary(
	liveCount, ongoingCount, attentionCount int32,
	topState sql.NullString,
	topRequiresAttention bool,
	topUpdatedAt sql.NullTime,
) *chatv1.ConversationWorkflowSummary {
	if liveCount <= 0 {
		return nil
	}

	summary := &chatv1.ConversationWorkflowSummary{
		LiveWorkflowCount:      liveCount,
		OngoingWorkflowCount:   ongoingCount,
		AttentionWorkflowCount: attentionCount,
		TopWorkflowState:       parseGigWorkflowState(topState.String),
		TopRequiresAttention:   topRequiresAttention,
	}
	if topUpdatedAt.Valid {
		summary.TopUpdatedAt = topUpdatedAt.Time.UnixMilli()
	}
	return summary
}

func conversationWorkflowSummaryLateral(viewerArg string) string {
	return fmt.Sprintf(`
        LEFT JOIN LATERAL (
            WITH workflow_rows AS (
                SELECT
                    COALESCE(
                        NULLIF(cwv.ribbon_item->>'workflow_state', ''),
                        NULLIF(cwv.detail_card->>'workflow_state', '')
                    ) AS workflow_state,
                    COALESCE(
                        (cwv.ribbon_item->>'requires_attention')::boolean,
                        (cwv.detail_card->>'requires_attention')::boolean,
                        false
                    ) AS requires_attention,
                    COALESCE(
                        (cwv.ribbon_item->>'is_terminal')::boolean,
                        (cwv.detail_card->>'is_terminal')::boolean,
                        false
                    ) AS is_terminal,
                    CASE
                        WHEN jsonb_typeof(cwv.detail_card->'actions') = 'array'
                        THEN jsonb_array_length(cwv.detail_card->'actions')
                        ELSE 0
                    END AS detail_action_count,
                    CASE
                        WHEN jsonb_typeof(cwv.ribbon_item->'secondary_actions') = 'array'
                        THEN jsonb_array_length(cwv.ribbon_item->'secondary_actions')
                        ELSE 0
                    END AS secondary_action_count,
                    CASE
                        WHEN jsonb_typeof(cwv.ribbon_item->'primary_action') = 'object'
                          AND cwv.ribbon_item->'primary_action' <> '{}'::jsonb
                        THEN 1
                        ELSE 0
                    END AS has_primary_action,
                    cwv.workflow_version,
                    cwv.workflow_instance_id,
                    cwv.updated_at
                FROM conversation_workflow_views cwv
                WHERE cwv.conversation_id = c.id
                  AND cwv.viewer_id = %s
            ),
            live_rows AS (
                SELECT
                    workflow_state,
                    requires_attention,
                    workflow_version,
                    workflow_instance_id,
                    updated_at
                FROM workflow_rows
                WHERE NOT is_terminal
                   OR detail_action_count > 0
                   OR secondary_action_count > 0
                   OR has_primary_action > 0
            ),
            top_row AS (
                SELECT workflow_state, requires_attention, updated_at
                FROM live_rows
                ORDER BY requires_attention DESC,
                         updated_at DESC,
                         workflow_version DESC,
                         workflow_instance_id ASC
                LIMIT 1
            )
            SELECT
                COUNT(*)::int AS live_workflow_count,
                COUNT(*) FILTER (
                    WHERE workflow_state IN (
                        'GIG_WORKFLOW_STATE_AWAITING_PRO_START',
                        'GIG_WORKFLOW_STATE_AWAITING_START_APPROVAL',
                        'GIG_WORKFLOW_STATE_IN_PROGRESS',
                        'GIG_WORKFLOW_STATE_COMPLETION_REQUESTED',
                        'GIG_WORKFLOW_STATE_CANCELLATION_REQUESTED_BY_CLIENT',
                        'GIG_WORKFLOW_STATE_CANCELLATION_REQUESTED_BY_PRO'
                    )
                )::int AS ongoing_workflow_count,
                COUNT(*) FILTER (WHERE requires_attention)::int AS attention_workflow_count,
                (SELECT workflow_state FROM top_row) AS top_workflow_state,
                COALESCE((SELECT requires_attention FROM top_row), false) AS top_requires_attention,
                (SELECT updated_at FROM top_row) AS top_updated_at
            FROM live_rows
        ) workflow_data ON TRUE
    `, viewerArg)
}

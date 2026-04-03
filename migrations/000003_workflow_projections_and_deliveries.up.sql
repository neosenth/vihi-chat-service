CREATE TABLE IF NOT EXISTS conversation_workflow_views (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id UUID NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    workflow_instance_id UUID NOT NULL,
    gig_id VARCHAR(255) NOT NULL,
    quote_id VARCHAR(255),
    viewer_id VARCHAR(255) NOT NULL,
    workflow_version BIGINT NOT NULL,
    source_event_id TEXT NOT NULL,
    ribbon_item JSONB NOT NULL,
    detail_card JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (conversation_id, workflow_instance_id, viewer_id)
);

CREATE INDEX IF NOT EXISTS idx_conversation_workflow_views_conversation
    ON conversation_workflow_views(conversation_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_conversation_workflow_views_viewer
    ON conversation_workflow_views(viewer_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_conversation_workflow_views_workflow
    ON conversation_workflow_views(workflow_instance_id, viewer_id);

CREATE TABLE IF NOT EXISTS message_deliveries (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    message_id UUID NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    user_id VARCHAR(255) NOT NULL,
    delivered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (message_id, user_id)
);

CREATE INDEX IF NOT EXISTS idx_message_deliveries_message_id
    ON message_deliveries(message_id);

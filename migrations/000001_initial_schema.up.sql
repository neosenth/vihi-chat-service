DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_user WHERE usename = current_user AND usesuper = true) THEN
        CREATE EXTENSION IF NOT EXISTS pgcrypto;
    ELSE
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgcrypto') THEN
             RAISE EXCEPTION 'Extension "pgcrypto" is required before running chat init schema as user %.', current_user;
        END IF;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS conversations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    type VARCHAR(20) NOT NULL,
    gig_id VARCHAR(255),
    direct_user_low VARCHAR(255),
    direct_user_high VARCHAR(255),
    next_message_seq BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS conversation_participants (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id UUID REFERENCES conversations(id) ON DELETE CASCADE,
    user_id VARCHAR(255) NOT NULL,
    username VARCHAR(255),
    avatar_url TEXT,
    last_read_at TIMESTAMPTZ,
    is_muted BOOLEAN DEFAULT false,
    UNIQUE(conversation_id, user_id)
);

CREATE INDEX IF NOT EXISTS idx_conversation_participants_user_id
    ON conversation_participants(user_id);
CREATE INDEX IF NOT EXISTS idx_conversation_participants_conversation_id
    ON conversation_participants(conversation_id);
CREATE INDEX IF NOT EXISTS idx_conversations_gig_id
    ON conversations(gig_id)
    WHERE gig_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_conversations_direct_pair_unique
    ON conversations(type, direct_user_low, direct_user_high);
CREATE INDEX IF NOT EXISTS idx_conversations_direct_pair_lookup
    ON conversations(direct_user_low, direct_user_high)
    WHERE direct_user_low IS NOT NULL
      AND direct_user_high IS NOT NULL;

CREATE TABLE IF NOT EXISTS messages (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id UUID REFERENCES conversations(id) ON DELETE CASCADE,
    sender_id VARCHAR(255) NOT NULL,
    content TEXT,
    message_type VARCHAR(64) NOT NULL,
    media_url TEXT,
    media_thumbnail_url TEXT,
    media_metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    content_share_id VARCHAR(255),
    profile_share_user_id VARCHAR(255),
    reply_to_id UUID REFERENCES messages(id) ON DELETE SET NULL,
    location_data JSONB,
    file_data JSONB,
    workflow_card_snapshot JSONB,
    gig_id VARCHAR(255),
    visible_to_user_id VARCHAR(255),
    workflow_instance_id UUID,
    workflow_event_id VARCHAR(160),
    workflow_version BIGINT NOT NULL DEFAULT 0,
    workflow_event_type TEXT,
    conversation_seq BIGINT NOT NULL,
    is_deleted BOOLEAN DEFAULT false,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_messages_conversation
    ON messages(conversation_id, conversation_seq DESC, id DESC)
    WHERE is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_messages_sender
    ON messages(sender_id);
CREATE INDEX IF NOT EXISTS idx_messages_profile_share_user_id
    ON messages(profile_share_user_id)
    WHERE profile_share_user_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_messages_reply_to_id
    ON messages(reply_to_id)
    WHERE reply_to_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_messages_location_data
    ON messages USING GIN (location_data);
CREATE INDEX IF NOT EXISTS idx_messages_file_data
    ON messages USING GIN (file_data);
CREATE INDEX IF NOT EXISTS idx_messages_gig_id
    ON messages(gig_id)
    WHERE gig_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_messages_visible_to_user_id
    ON messages(visible_to_user_id)
    WHERE visible_to_user_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_messages_workflow_instance_id
    ON messages(workflow_instance_id)
    WHERE workflow_instance_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_messages_workflow_event_id
    ON messages(workflow_event_id)
    WHERE workflow_event_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_messages_workflow_event_shared
    ON messages(conversation_id, workflow_event_id)
    WHERE workflow_event_id IS NOT NULL AND visible_to_user_id IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_messages_workflow_event_visible
    ON messages(conversation_id, workflow_event_id, visible_to_user_id)
    WHERE workflow_event_id IS NOT NULL AND visible_to_user_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS message_reads (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    message_id UUID NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    user_id VARCHAR(255) NOT NULL,
    read_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_message_reads_unique
    ON message_reads(message_id, user_id);
CREATE INDEX IF NOT EXISTS idx_message_reads_message_id
    ON message_reads(message_id);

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

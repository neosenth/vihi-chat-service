DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_user WHERE usename = current_user AND usesuper = true) THEN
        CREATE EXTENSION IF NOT EXISTS pgcrypto;
    ELSE
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgcrypto') THEN
             RAISE NOTICE 'Extension "pgcrypto" not found and user % does not have permissions to create it.', current_user;
        END IF;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS conversations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    type VARCHAR(20) NOT NULL,
    gig_id VARCHAR(255),
    direct_user_low VARCHAR(255),
    direct_user_high VARCHAR(255),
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
    workflow_anchor_key VARCHAR(160),
    workflow_anchor_kind TEXT,
    is_deleted BOOLEAN DEFAULT false,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_messages_conversation
    ON messages(conversation_id, created_at DESC)
    WHERE is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_messages_sender
    ON messages(sender_id);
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
CREATE INDEX IF NOT EXISTS idx_messages_workflow_anchor_key
    ON messages(workflow_anchor_key)
    WHERE workflow_anchor_key IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_messages_workflow_event_shared
    ON messages(conversation_id, workflow_event_id)
    WHERE workflow_event_id IS NOT NULL AND visible_to_user_id IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_messages_workflow_event_visible
    ON messages(conversation_id, workflow_event_id, visible_to_user_id)
    WHERE workflow_event_id IS NOT NULL AND visible_to_user_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_messages_workflow_anchor_visible
    ON messages(conversation_id, workflow_anchor_key, visible_to_user_id)
    WHERE workflow_anchor_key IS NOT NULL AND visible_to_user_id IS NOT NULL;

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

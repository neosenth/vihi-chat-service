ALTER TABLE messages
    ADD COLUMN IF NOT EXISTS workflow_instance_id UUID,
    ADD COLUMN IF NOT EXISTS smart_projection_key VARCHAR(160),
    ADD COLUMN IF NOT EXISTS smart_version BIGINT NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_messages_workflow_instance_id
    ON messages(workflow_instance_id)
    WHERE workflow_instance_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_messages_smart_projection_key
    ON messages(smart_projection_key)
    WHERE smart_projection_key IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_messages_smart_projection_shared
    ON messages(conversation_id, smart_projection_key)
    WHERE smart_projection_key IS NOT NULL AND visible_to_user_id IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_messages_smart_projection_visible
    ON messages(conversation_id, smart_projection_key, visible_to_user_id)
    WHERE smart_projection_key IS NOT NULL AND visible_to_user_id IS NOT NULL;

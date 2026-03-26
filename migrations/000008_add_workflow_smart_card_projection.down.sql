DROP INDEX IF EXISTS uq_messages_smart_projection_visible;
DROP INDEX IF EXISTS uq_messages_smart_projection_shared;
DROP INDEX IF EXISTS idx_messages_smart_projection_key;
DROP INDEX IF EXISTS idx_messages_workflow_instance_id;

ALTER TABLE messages
    DROP COLUMN IF EXISTS smart_version,
    DROP COLUMN IF EXISTS smart_projection_key,
    DROP COLUMN IF EXISTS workflow_instance_id;

-- Pre-pivot hygiene: the gig/workflow chat subsystem was removed with the
-- beauty pivot (proto v0.0.194 gutted the code paths) but its schema was left
-- orphaned. No code references any of these columns/tables.

DROP INDEX IF EXISTS idx_conversations_gig_id;
ALTER TABLE conversations DROP COLUMN IF EXISTS gig_id;

DROP INDEX IF EXISTS idx_messages_gig_id;
DROP INDEX IF EXISTS idx_messages_workflow_instance_id;
DROP INDEX IF EXISTS idx_messages_workflow_event_id;
DROP INDEX IF EXISTS uq_messages_workflow_event_shared;
DROP INDEX IF EXISTS uq_messages_workflow_event_visible;
ALTER TABLE messages
    DROP COLUMN IF EXISTS workflow_card_snapshot,
    DROP COLUMN IF EXISTS gig_id,
    DROP COLUMN IF EXISTS workflow_instance_id,
    DROP COLUMN IF EXISTS workflow_event_id,
    DROP COLUMN IF EXISTS workflow_version,
    DROP COLUMN IF EXISTS workflow_event_type;

DROP TABLE IF EXISTS conversation_workflow_views;

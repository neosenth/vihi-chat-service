DROP INDEX IF EXISTS idx_message_deliveries_message_id;
DROP TABLE IF EXISTS message_deliveries;

DROP INDEX IF EXISTS idx_conversation_workflow_projections_workflow;
DROP INDEX IF EXISTS idx_conversation_workflow_projections_viewer;
DROP INDEX IF EXISTS idx_conversation_workflow_projections_conversation;
DROP TABLE IF EXISTS conversation_workflow_projections;

DROP INDEX IF EXISTS idx_messages_smart_source_event_id;
ALTER TABLE messages
    DROP COLUMN IF EXISTS smart_source_event_id;

DROP INDEX IF EXISTS idx_message_deliveries_message_id;
DROP TABLE IF EXISTS message_deliveries;

DROP INDEX IF EXISTS idx_conversation_workflow_views_workflow;
DROP INDEX IF EXISTS idx_conversation_workflow_views_viewer;
DROP INDEX IF EXISTS idx_conversation_workflow_views_conversation;
DROP TABLE IF EXISTS conversation_workflow_views;

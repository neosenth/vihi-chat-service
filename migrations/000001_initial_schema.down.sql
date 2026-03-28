DROP INDEX IF EXISTS uq_messages_smart_projection_visible;
DROP INDEX IF EXISTS uq_messages_smart_projection_shared;
DROP INDEX IF EXISTS idx_messages_smart_projection_key;
DROP INDEX IF EXISTS idx_messages_workflow_instance_id;
DROP INDEX IF EXISTS idx_messages_visible_to_user_id;
DROP INDEX IF EXISTS idx_messages_gig_id;
DROP INDEX IF EXISTS idx_messages_file_data;
DROP INDEX IF EXISTS idx_messages_location_data;
DROP INDEX IF EXISTS idx_message_reads_message_id;
DROP INDEX IF EXISTS idx_message_reads_unique;
DROP INDEX IF EXISTS idx_messages_sender;
DROP INDEX IF EXISTS idx_messages_conversation;
DROP INDEX IF EXISTS idx_conversations_direct_pair_lookup;
DROP INDEX IF EXISTS idx_conversations_direct_pair_unique;
DROP INDEX IF EXISTS idx_conversations_gig_id;
DROP INDEX IF EXISTS idx_conversation_participants_conversation_id;
DROP INDEX IF EXISTS idx_conversation_participants_user_id;

DROP TABLE IF EXISTS message_reads;
DROP TABLE IF EXISTS messages;
DROP TABLE IF EXISTS conversation_participants;
DROP TABLE IF EXISTS conversations;

DROP EXTENSION IF EXISTS timescaledb CASCADE;

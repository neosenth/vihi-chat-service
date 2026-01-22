-- Drop indexes
DROP INDEX IF EXISTS idx_message_reads_message_id;
DROP INDEX IF EXISTS idx_message_reads_unique;
DROP INDEX IF EXISTS idx_messages_sender;
DROP INDEX IF EXISTS idx_messages_conversation;
DROP INDEX IF EXISTS idx_users_online;
DROP INDEX IF EXISTS idx_users_username;

-- Drop tables
DROP TABLE IF EXISTS message_reads;
DROP TABLE IF EXISTS messages;
DROP TABLE IF EXISTS conversation_participants;
DROP TABLE IF EXISTS conversations;
DROP TABLE IF EXISTS users;

DROP INDEX IF EXISTS idx_users_location;
ALTER TABLE users DROP COLUMN IF EXISTS location_id;

-- Drop locations table
DROP INDEX IF EXISTS idx_locations_name;
DROP INDEX IF EXISTS idx_locations_city;
DROP INDEX IF EXISTS idx_locations_country;
DROP TABLE IF EXISTS locations;

DROP INDEX IF EXISTS idx_messages_document_data;
ALTER TABLE messages DROP COLUMN IF EXISTS document_data;
-- Drop extension
DROP EXTENSION IF EXISTS timescaledb CASCADE;

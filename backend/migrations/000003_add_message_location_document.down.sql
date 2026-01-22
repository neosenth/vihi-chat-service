-- Remove location_data and document_data columns from messages table

DROP INDEX IF EXISTS idx_messages_document_data;
DROP INDEX IF EXISTS idx_messages_location_data;
ALTER TABLE messages DROP COLUMN IF EXISTS document_data;
ALTER TABLE messages DROP COLUMN IF EXISTS location_data;

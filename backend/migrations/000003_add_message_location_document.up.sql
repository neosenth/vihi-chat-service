-- Add location_data and document_data JSONB columns to messages table
-- These will store LocationData and DocumentData from the proto

ALTER TABLE messages ADD COLUMN IF NOT EXISTS location_data JSONB;
ALTER TABLE messages ADD COLUMN IF NOT EXISTS document_data JSONB;

-- Create GIN indexes for efficient JSONB queries
CREATE INDEX IF NOT EXISTS idx_messages_location_data ON messages USING GIN (location_data);
CREATE INDEX IF NOT EXISTS idx_messages_document_data ON messages USING GIN (document_data);

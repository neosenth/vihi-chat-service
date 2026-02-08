-- Rename "document" storage to "file" storage (no backward compatibility required).
-- Keeps existing data by renaming column/index.

ALTER TABLE IF EXISTS messages
  RENAME COLUMN document_data TO file_data;

DROP INDEX IF EXISTS idx_messages_document_data;
CREATE INDEX IF NOT EXISTS idx_messages_file_data ON messages USING GIN (file_data);


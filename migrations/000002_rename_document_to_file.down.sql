-- Rollback: rename "file" storage back to "document" storage.

DROP INDEX IF EXISTS idx_messages_file_data;

ALTER TABLE IF EXISTS messages
  RENAME COLUMN file_data TO document_data;

CREATE INDEX IF NOT EXISTS idx_messages_document_data ON messages USING GIN (document_data);


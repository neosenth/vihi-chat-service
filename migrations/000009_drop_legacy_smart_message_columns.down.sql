ALTER TABLE messages
  ADD COLUMN IF NOT EXISTS smart_message_type VARCHAR(50),
  ADD COLUMN IF NOT EXISTS smart_message_payload JSONB;

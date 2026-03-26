ALTER TABLE messages
  DROP COLUMN IF EXISTS smart_message_type,
  DROP COLUMN IF EXISTS smart_message_payload;

DROP INDEX IF EXISTS idx_conversations_job_id;
DROP INDEX IF EXISTS idx_messages_job_id;

ALTER TABLE conversations DROP COLUMN IF EXISTS job_id;

ALTER TABLE messages
  DROP COLUMN IF EXISTS smart_message_type,
  DROP COLUMN IF EXISTS smart_message_payload,
  DROP COLUMN IF EXISTS job_id;

-- Typed workflow smart cards and job context for chat/job integration.
ALTER TABLE messages ADD COLUMN IF NOT EXISTS smart_card JSONB;
ALTER TABLE messages ADD COLUMN IF NOT EXISTS job_id VARCHAR(255);

ALTER TABLE conversations ADD COLUMN IF NOT EXISTS job_id VARCHAR(255);

CREATE INDEX IF NOT EXISTS idx_messages_job_id ON messages(job_id) WHERE job_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_conversations_job_id ON conversations(job_id) WHERE job_id IS NOT NULL;

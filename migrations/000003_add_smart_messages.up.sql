-- Smart message and job context for gig economy (job-service integration)
ALTER TABLE messages ADD COLUMN IF NOT EXISTS smart_message_type VARCHAR(50);
ALTER TABLE messages ADD COLUMN IF NOT EXISTS smart_message_payload JSONB;
ALTER TABLE messages ADD COLUMN IF NOT EXISTS job_id VARCHAR(255);

ALTER TABLE conversations ADD COLUMN IF NOT EXISTS job_id VARCHAR(255);

CREATE INDEX IF NOT EXISTS idx_messages_job_id ON messages(job_id) WHERE job_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_conversations_job_id ON conversations(job_id) WHERE job_id IS NOT NULL;

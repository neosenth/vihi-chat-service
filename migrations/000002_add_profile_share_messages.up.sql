ALTER TABLE messages
    ADD COLUMN IF NOT EXISTS profile_share_user_id VARCHAR(255);

CREATE INDEX IF NOT EXISTS idx_messages_profile_share_user_id
    ON messages(profile_share_user_id)
    WHERE profile_share_user_id IS NOT NULL;

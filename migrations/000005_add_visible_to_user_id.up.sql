-- Scoped smart rows: only this participant sees the message in history (see GetMessages filter).
ALTER TABLE messages ADD COLUMN IF NOT EXISTS visible_to_user_id VARCHAR(255);

CREATE INDEX IF NOT EXISTS idx_messages_visible_to_user_id
    ON messages (visible_to_user_id)
    WHERE visible_to_user_id IS NOT NULL;

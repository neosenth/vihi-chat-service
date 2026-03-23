DROP INDEX IF EXISTS idx_messages_visible_to_user_id;
ALTER TABLE messages DROP COLUMN IF EXISTS visible_to_user_id;

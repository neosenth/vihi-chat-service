-- Improves shared-video listing query performance for conversation-level pagination.
CREATE INDEX IF NOT EXISTS idx_messages_conv_video_share_created_desc
ON messages (conversation_id, created_at DESC)
WHERE message_type = 'MESSAGE_TYPE_VIDEO_SHARE'
  AND is_deleted = false
  AND video_share_id IS NOT NULL
  AND video_share_id <> '';

CREATE INDEX IF NOT EXISTS idx_messages_conv_video_share_id
ON messages (conversation_id, video_share_id)
WHERE message_type = 'MESSAGE_TYPE_VIDEO_SHARE'
  AND is_deleted = false
  AND video_share_id IS NOT NULL
  AND video_share_id <> '';

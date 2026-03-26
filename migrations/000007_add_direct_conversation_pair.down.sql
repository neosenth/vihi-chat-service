DROP INDEX IF EXISTS idx_conversations_direct_pair_lookup;
DROP INDEX IF EXISTS idx_conversations_direct_pair_unique;

ALTER TABLE conversations
  DROP COLUMN IF EXISTS direct_user_high,
  DROP COLUMN IF EXISTS direct_user_low;

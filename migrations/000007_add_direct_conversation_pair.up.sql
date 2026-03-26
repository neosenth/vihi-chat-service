ALTER TABLE conversations
  ADD COLUMN IF NOT EXISTS direct_user_low VARCHAR(255),
  ADD COLUMN IF NOT EXISTS direct_user_high VARCHAR(255);

WITH conversation_user_sets AS (
  SELECT
    c.id,
    ARRAY(
      SELECT DISTINCT candidate.user_id
      FROM (
        SELECT cp.user_id
        FROM conversation_participants cp
        WHERE cp.conversation_id = c.id

        UNION

        SELECT m.sender_id AS user_id
        FROM messages m
        WHERE m.conversation_id = c.id
      ) AS candidate
      WHERE candidate.user_id IS NOT NULL
        AND BTRIM(candidate.user_id) <> ''
      ORDER BY candidate.user_id
    ) AS user_ids,
    COALESCE(
      (
        SELECT COUNT(DISTINCT cp.user_id)
        FROM conversation_participants cp
        WHERE cp.conversation_id = c.id
      ),
      0
    ) AS participant_count,
    (
      SELECT MAX(m.created_at)
      FROM messages m
      WHERE m.conversation_id = c.id
        AND m.is_deleted = false
    ) AS last_message_at
  FROM conversations c
  WHERE c.type = 'DIRECT'
),
ranked_pairs AS (
  SELECT
    cus.id,
    cus.user_ids[1] AS direct_user_low,
    cus.user_ids[2] AS direct_user_high,
    ROW_NUMBER() OVER (
      PARTITION BY cus.user_ids[1], cus.user_ids[2]
      ORDER BY
        cus.participant_count DESC,
        cus.last_message_at DESC NULLS LAST,
        c.updated_at DESC,
        c.created_at ASC,
        c.id ASC
    ) AS pair_rank
  FROM conversation_user_sets cus
  INNER JOIN conversations c ON c.id = cus.id
  WHERE array_length(cus.user_ids, 1) = 2
    AND cus.user_ids[1] <> cus.user_ids[2]
)
UPDATE conversations c
SET
  direct_user_low = CASE
    WHEN rp.pair_rank = 1 THEN rp.direct_user_low
    ELSE NULL
  END,
  direct_user_high = CASE
    WHEN rp.pair_rank = 1 THEN rp.direct_user_high
    ELSE NULL
  END
FROM ranked_pairs rp
WHERE c.id = rp.id;

CREATE UNIQUE INDEX IF NOT EXISTS idx_conversations_direct_pair_unique
  ON conversations (type, direct_user_low, direct_user_high);

CREATE INDEX IF NOT EXISTS idx_conversations_direct_pair_lookup
  ON conversations (direct_user_low, direct_user_high)
  WHERE direct_user_low IS NOT NULL
    AND direct_user_high IS NOT NULL;

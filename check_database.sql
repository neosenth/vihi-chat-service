-- Check if TimescaleDB extension is enabled
SELECT * FROM pg_extension WHERE extname = 'timescaledb';

-- Check if messages table exists and is a hypertable
SELECT * FROM timescaledb_information.hypertables WHERE hypertable_name = 'messages';

-- Count total messages
SELECT COUNT(*) as total_messages FROM messages;

-- View recent messages (last 20)
SELECT 
    m.id,
    m.conversation_id,
    m.sender_id,
    m.content,
    m.message_type,
    m.is_deleted,
    m.created_at,
    u.username as sender_username
FROM messages m
LEFT JOIN users u ON m.sender_id = u.id
ORDER BY m.created_at DESC
LIMIT 20;

-- Count messages by conversation
SELECT 
    conversation_id,
    COUNT(*) as message_count,
    MIN(created_at) as first_message,
    MAX(created_at) as last_message
FROM messages
WHERE is_deleted = false
GROUP BY conversation_id
ORDER BY last_message DESC;

-- Check conversations
SELECT 
    c.id,
    c.type,
    c.created_at,
    c.updated_at,
    COUNT(DISTINCT cp.user_id) as participant_count
FROM conversations c
LEFT JOIN conversation_participants cp ON c.id = cp.conversation_id
GROUP BY c.id, c.type, c.created_at, c.updated_at
ORDER BY c.updated_at DESC;

-- Check conversation participants with usernames
SELECT 
    cp.conversation_id,
    cp.user_id,
    cp.username,
    u.username as actual_username
FROM conversation_participants cp
LEFT JOIN users u ON cp.user_id = u.id
ORDER BY cp.conversation_id;

-- Check users
SELECT 
    id,
    username,
    is_online,
    last_seen_at,
    created_at
FROM users
ORDER BY created_at DESC;

-- Check message reads
SELECT 
    mr.message_id,
    mr.user_id,
    mr.read_at,
    m.sender_id,
    m.content
FROM message_reads mr
LEFT JOIN messages m ON mr.message_id = m.id
ORDER BY mr.read_at DESC
LIMIT 20;

-- Messages per day (time-series analysis - TimescaleDB feature)
SELECT 
    time_bucket('1 day', created_at) AS day,
    COUNT(*) as message_count
FROM messages
WHERE is_deleted = false
GROUP BY day
ORDER BY day DESC
LIMIT 30;

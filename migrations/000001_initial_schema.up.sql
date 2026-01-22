-- Enable TimescaleDB extension (conditional based on permission)
DO $$
BEGIN
    -- Only attempt to create extension if user is superuser
    IF EXISTS (SELECT 1 FROM pg_user WHERE usename = current_user AND usesuper = true) THEN
        CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;
        CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
    ELSE
        -- If not superuser, verify extension exists, otherwise migration might fail later
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
            RAISE NOTICE 'TimescaleDB extension not found and user % does not have permissions to create it. Ensure it is installed by an admin.', current_user;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'uuid-ossp') THEN
            RAISE NOTICE 'Extension "uuid-ossp" not found and user % does not have permissions to create it.', current_user;
        END IF;
    END IF;
END $$;

-- Users table
CREATE TABLE IF NOT EXISTS users (
    id VARCHAR(255) PRIMARY KEY,
    username VARCHAR(255) UNIQUE NOT NULL,
    avatar_url TEXT,
    is_online BOOLEAN DEFAULT false,
    last_seen_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_users_username ON users(username);
CREATE INDEX IF NOT EXISTS idx_users_online ON users(is_online);

-- Conversations table
CREATE TABLE IF NOT EXISTS conversations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    type VARCHAR(20) NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- Conversation participants table
CREATE TABLE IF NOT EXISTS conversation_participants (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id UUID REFERENCES conversations(id) ON DELETE CASCADE,
    user_id VARCHAR(255) NOT NULL,
    username VARCHAR(255),
    avatar_url TEXT,
    last_read_at TIMESTAMPTZ,
    is_muted BOOLEAN DEFAULT false,
    UNIQUE(conversation_id, user_id)
);

-- Messages table (hypertable for time-series)
CREATE TABLE IF NOT EXISTS messages (
    id UUID NOT NULL DEFAULT gen_random_uuid(),
    conversation_id UUID REFERENCES conversations(id) ON DELETE CASCADE,
    sender_id VARCHAR(255) NOT NULL,
    content TEXT,
    message_type VARCHAR(64) NOT NULL,
    media_url TEXT,
    media_thumbnail_url TEXT,
    video_share_id VARCHAR(255),
    reply_to_id UUID,
    location_data JSONB,
    document_data JSONB,
    is_deleted BOOLEAN DEFAULT false,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (id, created_at)
);

-- Convert messages to hypertable (PRIMARY KEY must include partitioning column)
SELECT create_hypertable('messages', 'created_at', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_messages_conversation ON messages(conversation_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_messages_sender ON messages(sender_id);
-- Create GIN indexes for efficient JSONB queries
CREATE INDEX IF NOT EXISTS idx_messages_location_data ON messages USING GIN (location_data);
CREATE INDEX IF NOT EXISTS idx_messages_document_data ON messages USING GIN (document_data);

-- Message reads table
CREATE TABLE IF NOT EXISTS message_reads (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    message_id UUID NOT NULL,
    user_id VARCHAR(255) NOT NULL,
    read_at TIMESTAMPTZ DEFAULT NOW()
);

-- Create unique index (without FK constraint - TimescaleDB limitation)
CREATE UNIQUE INDEX IF NOT EXISTS idx_message_reads_unique ON message_reads(message_id, user_id);

-- Create index for message lookup
CREATE INDEX IF NOT EXISTS idx_message_reads_message_id ON message_reads(message_id);

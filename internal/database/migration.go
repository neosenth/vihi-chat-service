package database

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	// Enable TimescaleDB extension
	_, err := db.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;`)
	if err != nil {
		return fmt.Errorf("failed to enable TimescaleDB extension: %w", err)
	}
	fmt.Println("✅ TimescaleDB extension enabled")

	// Users table
	_, err = db.Exec(ctx, `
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
    `)
	if err != nil {
		return fmt.Errorf("failed to create users table: %w", err)
	}
	fmt.Println("✅ Users table created")

	// Messages table (hypertable for time-series)
	_, err = db.Exec(ctx, `
        CREATE TABLE IF NOT EXISTS conversations (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            type VARCHAR(20) NOT NULL,
            created_at TIMESTAMPTZ DEFAULT NOW(),
            updated_at TIMESTAMPTZ DEFAULT NOW()
        );
        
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
        
        CREATE TABLE IF NOT EXISTS messages (
            id UUID NOT NULL DEFAULT gen_random_uuid(),
            conversation_id UUID REFERENCES conversations(id) ON DELETE CASCADE,
            sender_id VARCHAR(255) NOT NULL,
            content TEXT,
            -- Must fit values like "MESSAGE_TYPE_VIDEO_SHARE" (24 chars).
            message_type VARCHAR(64) NOT NULL,
            media_url TEXT,
            media_thumbnail_url TEXT,
            video_share_id VARCHAR(255),
            reply_to_id UUID,
            is_deleted BOOLEAN DEFAULT false,
            created_at TIMESTAMPTZ DEFAULT NOW(),
            updated_at TIMESTAMPTZ DEFAULT NOW(),
            PRIMARY KEY (id, created_at)
        );
        
        -- Convert messages to hypertable (PRIMARY KEY must include partitioning column)
        SELECT create_hypertable('messages', 'created_at', if_not_exists => TRUE);
        
        CREATE INDEX IF NOT EXISTS idx_messages_conversation ON messages(conversation_id, created_at DESC);
        CREATE INDEX IF NOT EXISTS idx_messages_sender ON messages(sender_id);
    `)
	if err != nil {
		return fmt.Errorf("failed to create conversations/messages tables: %w", err)
	}

	// Ensure existing DBs created with older schema can store full enum strings.
	// (e.g. "MESSAGE_TYPE_DOCUMENT" won't fit in VARCHAR(20) and inserts fail.)
	_, err = db.Exec(ctx, `
        ALTER TABLE IF EXISTS messages
        ALTER COLUMN message_type TYPE VARCHAR(64);
    `)
	if err != nil {
		return fmt.Errorf("failed to alter messages.message_type: %w", err)
	}
	
	// Create message_reads table separately (after hypertable conversion)
	_, err = db.Exec(ctx, `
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
    `)
	if err != nil {
		return fmt.Errorf("failed to create conversations/messages tables: %w", err)
	}
	fmt.Println("✅ Conversations and messages tables created")
	return nil
}

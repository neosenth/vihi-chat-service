package repository

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
)

func (r *ChatRepository) MarkMessageDelivered(ctx context.Context, conversationID, messageID, userID string) (*chatv1.MessageDelivered, bool, error) {
	var deliveredAt time.Time
	err := r.db.QueryRow(ctx, `
		WITH inserted AS (
			INSERT INTO message_deliveries (message_id, user_id)
			SELECT m.id, $3
			FROM messages m
			WHERE m.id = $2::uuid
			  AND m.conversation_id = $1::uuid
			  AND m.is_deleted = false
			  AND m.sender_id <> $3
			  AND (m.visible_to_user_id IS NULL OR m.visible_to_user_id = $3)
			ON CONFLICT (message_id, user_id) DO NOTHING
			RETURNING delivered_at
		)
		SELECT delivered_at FROM inserted LIMIT 1
	`, conversationID, messageID, userID).Scan(&deliveredAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return &chatv1.MessageDelivered{
		ConversationId: conversationID,
		MessageId:      messageID,
		UserId:         userID,
		DeliveredAt:    deliveredAt.UnixMilli(),
	}, true, nil
}

func (r *ChatRepository) GetMessageSenderID(ctx context.Context, conversationID, messageID string) (string, error) {
	var senderID string
	err := r.db.QueryRow(ctx, `
		SELECT sender_id
		FROM messages
		WHERE id = $1::uuid
		  AND conversation_id = $2::uuid
		  AND is_deleted = false
		LIMIT 1
	`, messageID, conversationID).Scan(&senderID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", nil
		}
		return "", err
	}
	return strings.TrimSpace(senderID), nil
}

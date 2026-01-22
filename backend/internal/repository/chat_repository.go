package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/config"
	"git.xsenth.com/neosenth/vihi-chat-service/backend/internal/database"
	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type ChatRepository struct {
	db  *pgxpool.Pool
	cfg *config.Config
}

func New(cfg *config.Config) *ChatRepository {
	db, err := pgxpool.New(context.Background(), cfg.DBURL)
	if err != nil {
		panic(fmt.Sprintf("Failed to connect to database: %v", err))
	}

	// Run migrations - CRITICAL: check for errors
	if err := database.Migrate(context.Background(), db); err != nil {
		panic(fmt.Sprintf("Failed to run database migrations: %v", err))
	}

	fmt.Println("✅ Database migrations completed successfully")

	return &ChatRepository{db: db, cfg: cfg}
}

func (r *ChatRepository) GetConversations(ctx context.Context, userID string, pagination *commonv1.PaginationRequest) ([]*chatv1.Conversation, error) {
	query := `
        SELECT c.id, c.type, c.created_at, c.updated_at,
               json_agg(json_build_object(
                   'user_id', COALESCE(cp.user_id, u.id),
                   'username', COALESCE(cp.username, u.username, cp.user_id),
                   'avatar_url', COALESCE(cp.avatar_url, u.avatar_url),
                   'last_read_at', cp.last_read_at,
                   'is_muted', cp.is_muted
               )) as participants,
               m.content as last_message_content,
               m.created_at as last_message_time,
               COALESCE((
                   SELECT COUNT(*)
                   FROM messages m2
                   LEFT JOIN message_reads mr ON mr.message_id = m2.id AND mr.user_id = $1
                   WHERE m2.conversation_id = c.id 
                     AND m2.is_deleted = false 
                     AND m2.sender_id != $1
                     AND mr.message_id IS NULL
               ), 0) as unread_count
        FROM conversations c
        LEFT JOIN conversation_participants cp ON c.id = cp.conversation_id
        LEFT JOIN users u ON cp.user_id = u.id
        LEFT JOIN messages m ON c.id = m.conversation_id AND m.is_deleted = false
                         AND m.created_at = (SELECT MAX(created_at) FROM messages WHERE conversation_id = c.id AND is_deleted = false)
        WHERE cp.user_id = $1
        GROUP BY c.id, c.type, c.created_at, c.updated_at, 
                 m.content, m.created_at
        ORDER BY c.updated_at DESC
        LIMIT $2 OFFSET $3
    `

	rows, err := r.db.Query(ctx, query, userID, pagination.Limit, pagination.Offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var conversations []*chatv1.Conversation
	for rows.Next() {
		var conv chatv1.Conversation
		var participantsJSON []byte
		var lastMsgContent sql.NullString
		var unreadCount int32
		var typeStr string
		var createdAt, updatedAt time.Time
		var lastMsgTime sql.NullTime

		err := rows.Scan(
			&conv.Id, &typeStr, &createdAt, &updatedAt,
			&participantsJSON, &lastMsgContent, &lastMsgTime, &unreadCount,
		)

		if err != nil {
			return nil, err
		}

		// Convert timestamps to Unix milliseconds
		conv.CreatedAt = createdAt.UnixMilli()
		conv.UpdatedAt = updatedAt.UnixMilli()

		// Convert string type to enum
		switch typeStr {
		case "DIRECT":
			conv.Type = chatv1.ConversationType_CONVERSATION_TYPE_DIRECT
		case "GROUP":
			conv.Type = chatv1.ConversationType_CONVERSATION_TYPE_GROUP
		default:
			conv.Type = chatv1.ConversationType_CONVERSATION_TYPE_DIRECT
		}

		// Parse participants JSON
		var participantsData []struct {
			UserID   string `json:"user_id"`
			Username string `json:"username"`
		}
		if err := json.Unmarshal(participantsJSON, &participantsData); err == nil {
			// Filter out current user to show only the other participant
			conv.Participants = make([]*chatv1.Participant, 0)
			for _, p := range participantsData {
				if p.UserID != userID {
					// Ensure username is not empty - use user_id as fallback
					displayUsername := p.Username
					if displayUsername == "" {
						displayUsername = p.UserID
					}
					conv.Participants = append(conv.Participants, &chatv1.Participant{
						UserId:   p.UserID,
						Username: displayUsername,
					})
				}
			}
		} else {
			conv.Participants = []*chatv1.Participant{}
		}

		// If no participants found after filtering, try to get the other user from the conversation
		// This can happen if the current user is the only participant in the JSON
		if len(conv.Participants) == 0 {
			// Query to find the other participant directly
			var otherUserID, otherUsername string
			err := r.db.QueryRow(ctx, `
				SELECT cp.user_id, COALESCE(cp.username, u.username, cp.user_id) as username
				FROM conversation_participants cp
				LEFT JOIN users u ON cp.user_id = u.id
				WHERE cp.conversation_id = $1 AND cp.user_id != $2
				LIMIT 1
			`, conv.Id, userID).Scan(&otherUserID, &otherUsername)
			if err == nil && otherUserID != "" {
				conv.Participants = append(conv.Participants, &chatv1.Participant{
					UserId:   otherUserID,
					Username: otherUsername,
				})
			}
		}
		conv.UnreadCount = int32(unreadCount)

		// Set last message content if available
		if lastMsgContent.Valid {
			conv.LastMessage = &chatv1.Message{
				Content: lastMsgContent.String,
			}
			if lastMsgTime.Valid {
				conv.LastMessage.CreatedAt = lastMsgTime.Time.UnixMilli()
			}
		}

		conversations = append(conversations, &conv)
	}
	return conversations, nil
}

func (r *ChatRepository) GetOrCreateConversation(ctx context.Context, userID, otherUserID string) (*chatv1.Conversation, bool, error) {
	// Try to find existing conversation - check both user orders
	var convID string
	err := r.db.QueryRow(ctx, `
        SELECT DISTINCT c.id FROM conversations c
        WHERE c.id IN (
            SELECT cp1.conversation_id 
            FROM conversation_participants cp1
            JOIN conversation_participants cp2 ON cp1.conversation_id = cp2.conversation_id
            WHERE cp1.user_id = $1 AND cp2.user_id = $2
        )
        LIMIT 1
    `, userID, otherUserID).Scan(&convID)

	if err == nil && convID != "" {
		conv, err := r.getConversationByID(ctx, convID, userID)
		if err != nil {
			return nil, false, err
		}
		return conv, false, nil
	}

	// Create new conversation
	convID = uuid.New().String()

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx, "INSERT INTO conversations (id, type) VALUES ($1, $2)", convID, "DIRECT")
	if err != nil {
		return nil, false, err
	}

	// Get usernames from users table
	var userUsername, otherUsername string
	err = tx.QueryRow(ctx, "SELECT username FROM users WHERE id = $1", userID).Scan(&userUsername)
	if err != nil {
		userUsername = userID // Fallback to user ID if not found
	}
	err = tx.QueryRow(ctx, "SELECT username FROM users WHERE id = $1", otherUserID).Scan(&otherUsername)
	if err != nil {
		otherUsername = otherUserID // Fallback to user ID if not found
	}

	_, err = tx.Exec(ctx, `
        INSERT INTO conversation_participants (conversation_id, user_id, username) 
        VALUES ($1, $2, $3), ($1, $4, $5)
    `, convID, userID, userUsername, otherUserID, otherUsername)
	if err != nil {
		return nil, false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, false, err
	}

	conv, err := r.getConversationByID(ctx, convID, userID)
	return conv, true, err
}

func (r *ChatRepository) getConversationByID(ctx context.Context, convID string, currentUserID string) (*chatv1.Conversation, error) {
	var conv chatv1.Conversation
	var participantsJSON []byte
	var typeStr string
	var createdAt, updatedAt time.Time

	err := r.db.QueryRow(ctx, `
        SELECT c.id, c.type, c.created_at, c.updated_at,
               COALESCE(json_agg(json_build_object(
                   'user_id', COALESCE(cp.user_id, u.id),
                   'username', COALESCE(cp.username, u.username, cp.user_id)
               )) FILTER (WHERE cp.user_id IS NOT NULL), '[]'::json) as participants
        FROM conversations c
        LEFT JOIN conversation_participants cp ON c.id = cp.conversation_id
        LEFT JOIN users u ON cp.user_id = u.id
        WHERE c.id = $1
        GROUP BY c.id, c.type, c.created_at, c.updated_at
    `, convID).Scan(&conv.Id, &typeStr, &createdAt, &updatedAt, &participantsJSON)

	if err != nil {
		return nil, err
	}

	// Convert timestamps to Unix milliseconds
	conv.CreatedAt = createdAt.UnixMilli()
	conv.UpdatedAt = updatedAt.UnixMilli()

	// Convert string type to enum
	switch typeStr {
	case "DIRECT":
		conv.Type = chatv1.ConversationType_CONVERSATION_TYPE_DIRECT
	case "GROUP":
		conv.Type = chatv1.ConversationType_CONVERSATION_TYPE_GROUP
	default:
		conv.Type = chatv1.ConversationType_CONVERSATION_TYPE_DIRECT
	}

	// Parse participants JSON and filter out current user
	var participantsData []struct {
		UserID   string `json:"user_id"`
		Username string `json:"username"`
	}
	if err := json.Unmarshal(participantsJSON, &participantsData); err == nil {
		conv.Participants = make([]*chatv1.Participant, 0, len(participantsData))
		for _, p := range participantsData {
			// Filter out current user - only show the other participant
			if p.UserID != currentUserID {
				conv.Participants = append(conv.Participants, &chatv1.Participant{
					UserId:   p.UserID,
					Username: p.Username,
				})
			}
		}
	} else {
		conv.Participants = []*chatv1.Participant{}
	}

	// Ensure at least one participant is returned (fallback to other user ID if needed)
	if len(conv.Participants) == 0 {
		// This shouldn't happen, but add a fallback
		conv.Participants = []*chatv1.Participant{}
	}

	return &conv, nil
}

func (r *ChatRepository) CreateMessage(ctx context.Context, msg *chatv1.Message) error {
	createdAt := time.UnixMilli(msg.CreatedAt)
	updatedAt := time.UnixMilli(msg.UpdatedAt)

	// Handle empty UpdatedAt
	if msg.UpdatedAt == 0 {
		updatedAt = createdAt
	}

	// Handle null media URLs
	var mediaURL, mediaThumbnailURL interface{}
	if msg.MediaUrl != "" {
		mediaURL = msg.MediaUrl
	}
	if msg.MediaThumbnailUrl != "" {
		mediaThumbnailURL = msg.MediaThumbnailUrl
	}

	// Handle video_share_id
	var videoShareID interface{}
	if msg.VideoShareId != "" {
		videoShareID = msg.VideoShareId
	}

	// Handle reply_to_id
	var replyToID interface{}
	if msg.ReplyToId != "" {
		replyToID = msg.ReplyToId
	}

	// Handle location_data (JSONB)
	var locationData interface{}
	if msg.Location != nil {
		locationJSON := map[string]interface{}{
			"latitude":  msg.Location.Latitude,
			"longitude":  msg.Location.Longitude,
			"place_name": msg.Location.PlaceName,
			"address":    msg.Location.Address,
			"map_url":   msg.Location.MapUrl,
		}
		locationBytes, err := json.Marshal(locationJSON)
		if err == nil {
			locationData = locationBytes // Use []byte for JSONB
		}
	}

	// Handle document_data (JSONB)
	var documentData interface{}
	if msg.Document != nil {
		documentJSON := map[string]interface{}{
			"filename":      msg.Document.Filename,
			"mime_type":     msg.Document.MimeType,
			"file_size":     msg.Document.FileSize,
			"thumbnail_url": msg.Document.ThumbnailUrl,
			"page_count":    msg.Document.PageCount,
		}
		documentBytes, err := json.Marshal(documentJSON)
		if err == nil {
			documentData = documentBytes // Use []byte for JSONB
		}
	}

	_, err := r.db.Exec(ctx, `
        INSERT INTO messages (
            id, conversation_id, sender_id, content, message_type, 
            media_url, media_thumbnail_url, video_share_id, reply_to_id,
            location_data, document_data, created_at, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
    `, msg.Id, msg.ConversationId, msg.SenderId, msg.Content,
		msg.MessageType.String(), mediaURL, mediaThumbnailURL, videoShareID, replyToID,
		locationData, documentData, createdAt, updatedAt)
	return err
}

func (r *ChatRepository) GetMessages(ctx context.Context, convID string, pagination *commonv1.PaginationRequest) ([]*chatv1.Message, error) {
	query := `
        SELECT m.id, m.conversation_id, m.sender_id, m.content, m.message_type,
               m.media_url, m.media_thumbnail_url, m.video_share_id, m.reply_to_id,
               m.location_data, m.document_data, m.created_at, m.updated_at,
               COALESCE(array_agg(DISTINCT mr.user_id) FILTER (WHERE mr.user_id IS NOT NULL), ARRAY[]::text[]) as read_by,
               u.username as sender_username
        FROM messages m
        LEFT JOIN message_reads mr ON m.id = mr.message_id
        LEFT JOIN users u ON m.sender_id = u.id
        WHERE m.conversation_id = $1 AND m.is_deleted = false
        GROUP BY m.id, m.conversation_id, m.sender_id, m.content, m.message_type,
                 m.media_url, m.media_thumbnail_url, m.video_share_id, m.reply_to_id,
                 m.location_data, m.document_data, m.created_at, m.updated_at, u.username
        ORDER BY m.created_at ASC
        LIMIT $2 OFFSET $3
    `

	rows, err := r.db.Query(ctx, query, convID, pagination.Limit, pagination.Offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var messages []*chatv1.Message
	for rows.Next() {
		var msg chatv1.Message
		var readBy []string
		var senderUsername sql.NullString
		var messageTypeStr string
		var createdAt, updatedAt time.Time
		var mediaUrl, mediaThumbnailUrl sql.NullString
		var content sql.NullString
		var videoShareID sql.NullString
		var replyToID sql.NullString
		var locationDataBytes, documentDataBytes []byte

		err := rows.Scan(&msg.Id, &msg.ConversationId, &msg.SenderId,
			&content, &messageTypeStr, &mediaUrl,
			&mediaThumbnailUrl, &videoShareID, &replyToID,
			&locationDataBytes, &documentDataBytes, &createdAt, &updatedAt,
			&readBy, &senderUsername)
		if err != nil {
			return nil, err
		}

		// Handle nullable content
		if content.Valid {
			msg.Content = content.String
		}

		// Handle nullable media URLs
		if mediaUrl.Valid {
			msg.MediaUrl = mediaUrl.String
		}
		if mediaThumbnailUrl.Valid {
			msg.MediaThumbnailUrl = mediaThumbnailUrl.String
		}

		// Handle video_share_id
		if videoShareID.Valid {
			msg.VideoShareId = videoShareID.String
		}

		// Handle reply_to_id
		if replyToID.Valid {
			msg.ReplyToId = replyToID.String
		}

		// Handle location_data (JSONB)
		if len(locationDataBytes) > 0 {
			var locationData map[string]interface{}
			if err := json.Unmarshal(locationDataBytes, &locationData); err == nil {
				msg.Location = &chatv1.LocationData{}
				if lat, ok := locationData["latitude"].(float64); ok {
					msg.Location.Latitude = lat
				}
				if lon, ok := locationData["longitude"].(float64); ok {
					msg.Location.Longitude = lon
				}
				if placeName, ok := locationData["place_name"].(string); ok {
					msg.Location.PlaceName = placeName
				}
				if address, ok := locationData["address"].(string); ok {
					msg.Location.Address = address
				}
				if mapUrl, ok := locationData["map_url"].(string); ok {
					msg.Location.MapUrl = mapUrl
				}
			}
		}

		// Handle document_data (JSONB)
		if len(documentDataBytes) > 0 {
			var documentData map[string]interface{}
			if err := json.Unmarshal(documentDataBytes, &documentData); err == nil {
				msg.Document = &chatv1.DocumentData{}
				if filename, ok := documentData["filename"].(string); ok {
					msg.Document.Filename = filename
				}
				if mimeType, ok := documentData["mime_type"].(string); ok {
					msg.Document.MimeType = mimeType
				}
				if fileSize, ok := documentData["file_size"].(float64); ok {
					msg.Document.FileSize = int64(fileSize)
				}
				if thumbnailUrl, ok := documentData["thumbnail_url"].(string); ok {
					msg.Document.ThumbnailUrl = thumbnailUrl
				}
				if pageCount, ok := documentData["page_count"].(float64); ok {
					msg.Document.PageCount = int32(pageCount)
				}
			}
		}

		// Convert string message type to enum
		switch messageTypeStr {
		case "MESSAGE_TYPE_TEXT":
			msg.MessageType = chatv1.MessageType_MESSAGE_TYPE_TEXT
		case "MESSAGE_TYPE_IMAGE":
			msg.MessageType = chatv1.MessageType_MESSAGE_TYPE_IMAGE
		case "MESSAGE_TYPE_VIDEO":
			msg.MessageType = chatv1.MessageType_MESSAGE_TYPE_VIDEO
		case "MESSAGE_TYPE_VIDEO_SHARE":
			msg.MessageType = chatv1.MessageType_MESSAGE_TYPE_VIDEO_SHARE
		case "MESSAGE_TYPE_DOCUMENT":
			msg.MessageType = chatv1.MessageType_MESSAGE_TYPE_DOCUMENT
		case "MESSAGE_TYPE_LOCATION":
			msg.MessageType = chatv1.MessageType_MESSAGE_TYPE_LOCATION
		default:
			msg.MessageType = chatv1.MessageType_MESSAGE_TYPE_TEXT
		}

		// Convert timestamps to Unix milliseconds
		msg.CreatedAt = createdAt.UnixMilli()
		msg.UpdatedAt = updatedAt.UnixMilli()

		msg.ReadBy = readBy
		username := msg.SenderId
		if senderUsername.Valid {
			username = senderUsername.String
		}
		msg.Sender = &chatv1.UserSummary{
			Id:       msg.SenderId,
			Username: username,
		}
		messages = append(messages, &msg)
	}
	return messages, nil
}

func (r *ChatRepository) GetConversationParticipants(ctx context.Context, convID string) ([]string, error) {
	rows, err := r.db.Query(ctx, `
        SELECT user_id FROM conversation_participants
        WHERE conversation_id = $1
    `, convID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var userIDs []string
	for rows.Next() {
		var userID string
		if err := rows.Scan(&userID); err != nil {
			return nil, err
		}
		userIDs = append(userIDs, userID)
	}
	return userIDs, nil
}

func (r *ChatRepository) UpdateConversationLastMessage(ctx context.Context, convID string, msg *chatv1.Message) error {
	_, err := r.db.Exec(ctx, `
        UPDATE conversations 
        SET updated_at = $1 
        WHERE id = $2
    `, time.Now(), convID)
	return err
}

func (r *ChatRepository) MarkAsRead(ctx context.Context, convID, msgID, userID string) (int, error) {
	var count int

	// If message_id is empty, mark all unread messages in the conversation as read.
	if msgID == "" {
		result, err := r.db.Exec(ctx, `
			INSERT INTO message_reads (message_id, user_id)
			SELECT m.id, $2
			FROM messages m
			LEFT JOIN message_reads mr ON mr.message_id = m.id AND mr.user_id = $2
			WHERE m.conversation_id = $1::uuid
			  AND m.is_deleted = false
			  AND m.sender_id != $2
			  AND mr.message_id IS NULL
		`, convID, userID)
		if err != nil {
			return 0, err
		}
		count = int(result.RowsAffected())
	} else {
		result, err := r.db.Exec(ctx, `
			INSERT INTO message_reads (message_id, user_id)
			VALUES ($1::uuid, $2)
			ON CONFLICT (message_id, user_id) DO NOTHING
		`, msgID, userID)
		if err != nil {
			return 0, err
		}
		count = int(result.RowsAffected())
	}

	// Update participant last_read_at
	_, err := r.db.Exec(ctx, `
        UPDATE conversation_participants 
        SET last_read_at = NOW() 
        WHERE conversation_id = $1::uuid AND user_id = $2
    `, convID, userID)

	return count, err
}

func (r *ChatRepository) CreateOrUpdateUser(ctx context.Context, userID, username string) error {
	_, err := r.db.Exec(ctx, `
        INSERT INTO users (id, username, is_online, last_seen_at, updated_at)
        VALUES ($1, $2, true, NOW(), NOW())
        ON CONFLICT (id) 
        DO UPDATE SET 
            username = EXCLUDED.username,
            is_online = true,
            last_seen_at = NOW(),
            updated_at = NOW()
    `, userID, username)
	return err
}

func (r *ChatRepository) UpdateUserOnlineStatus(ctx context.Context, userID string, isOnline bool) error {
	_, err := r.db.Exec(ctx, `
        UPDATE users 
        SET is_online = $1, last_seen_at = NOW(), updated_at = NOW()
        WHERE id = $2
    `, isOnline, userID)
	return err
}

func (r *ChatRepository) SearchUsers(ctx context.Context, query string, limit int32, excludeUserID string) ([]map[string]interface{}, error) {
	var rows pgx.Rows
	var err error

	if query != "" {
		rows, err = r.db.Query(ctx, `
            SELECT id, username, avatar_url, is_online, last_seen_at
            FROM users
            WHERE id != $1 AND LOWER(username) LIKE LOWER($2)
            ORDER BY is_online DESC, username ASC
            LIMIT $3
        `, excludeUserID, "%"+query+"%", limit)
	} else {
		rows, err = r.db.Query(ctx, `
            SELECT id, username, avatar_url, is_online, last_seen_at
            FROM users
            WHERE id != $1
            ORDER BY is_online DESC, username ASC
            LIMIT $2
        `, excludeUserID, limit)
	}

	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var users []map[string]interface{}
	for rows.Next() {
		var id, username string
		var avatarURL sql.NullString
		var isOnline bool
		var lastSeenAt sql.NullTime

		err := rows.Scan(&id, &username, &avatarURL, &isOnline, &lastSeenAt)
		if err != nil {
			return nil, err
		}

		user := map[string]interface{}{
			"id":        id,
			"username":  username,
			"is_online": isOnline,
		}

		if avatarURL.Valid {
			user["avatar_url"] = avatarURL.String
		} else {
			user["avatar_url"] = nil
		}

		users = append(users, user)
	}

	return users, nil
}

func (r *ChatRepository) GetUserByID(ctx context.Context, userID string) (*map[string]interface{}, error) {
	var id, username string
	var avatarURL sql.NullString
	var isOnline bool
	var lastSeenAt sql.NullTime

	err := r.db.QueryRow(ctx, `
        SELECT id, username, avatar_url, is_online, last_seen_at
        FROM users
        WHERE id = $1
    `, userID).Scan(&id, &username, &avatarURL, &isOnline, &lastSeenAt)

	if err != nil {
		return nil, err
	}

	user := map[string]interface{}{
		"id":        id,
		"username":  username,
		"is_online": isOnline,
	}

	if avatarURL.Valid {
		user["avatar_url"] = avatarURL.String
	} else {
		user["avatar_url"] = nil
	}

	if lastSeenAt.Valid {
		user["last_seen_at"] = lastSeenAt.Time.Unix()
	}

	return &user, nil
}

// GetUserIDByUsername returns the canonical user ID for a username.
func (r *ChatRepository) GetUserIDByUsername(ctx context.Context, username string) (string, error) {
	var id string
	err := r.db.QueryRow(ctx, `
        SELECT id
        FROM users
        WHERE username = $1
        LIMIT 1
    `, username).Scan(&id)
	if err != nil {
		return "", err
	}
	return id, nil
}

func (r *ChatRepository) SetUserOffline(ctx context.Context, userID string) error {
	_, err := r.db.Exec(ctx, `
        UPDATE users 
        SET is_online = false, last_seen_at = NOW(), updated_at = NOW()
        WHERE id = $1
    `, userID)
	return err
}

func (r *ChatRepository) DeleteMessage(ctx context.Context, msgID, userID string) error {
	_, err := r.db.Exec(ctx, `
        UPDATE messages 
        SET is_deleted = true, updated_at = NOW()
        WHERE id = $1::uuid AND sender_id = $2
    `, msgID, userID)
	return err
}

func (r *ChatRepository) GetUnreadCounts(ctx context.Context, userID string) (map[string]int32, error) {
	rows, err := r.db.Query(ctx, `
		SELECT conversation_id, COUNT(*) as unread_count
		FROM messages m
		LEFT JOIN message_reads mr ON mr.message_id = m.id AND mr.user_id = $1
		INNER JOIN conversation_participants cp ON cp.conversation_id = m.conversation_id AND cp.user_id = $1
		WHERE m.is_deleted = false 
		  AND m.sender_id != $1
		  AND mr.message_id IS NULL
		GROUP BY conversation_id
	`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	counts := make(map[string]int32)
	for rows.Next() {
		var convID string
		var count int32
		if err := rows.Scan(&convID, &count); err != nil {
			return nil, err
		}
		counts[convID] = count
	}

	return counts, nil
}

func (r *ChatRepository) Close() {
	r.db.Close()
}

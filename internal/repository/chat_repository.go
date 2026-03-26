package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-chat-service/internal/client"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/config"
	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	userv1 "git.xsenth.com/neosenth/vihi-gen-go/user/v1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog/log"
	"google.golang.org/protobuf/encoding/protojson"
)

// ErrSmartMessagePayloadUpdateNotFound is returned when no SMART row matches conversation_id + message_id.
var ErrSmartMessagePayloadUpdateNotFound = errors.New("smart message not found or not updatable")

type ChatRepository struct {
	db         *pgxpool.Pool
	cfg        *config.Config
	userClient *client.UserClient
}

type SharedVideoItem struct {
	VideoID        string
	SharedByUserID string
	SharedAtMs     int64
}

func canonicalDirectConversationPair(userID, otherUserID string) (string, string) {
	userID = strings.TrimSpace(userID)
	otherUserID = strings.TrimSpace(otherUserID)
	if strings.Compare(userID, otherUserID) <= 0 {
		return userID, otherUserID
	}
	return otherUserID, userID
}

func nullableString(value string) interface{} {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return nil
	}
	return trimmed
}

func New(cfg *config.Config, userClient *client.UserClient) *ChatRepository {
	db, err := pgxpool.New(context.Background(), cfg.GetDatabaseURL())
	if err != nil {
		panic(fmt.Sprintf("Failed to connect to database: %v", err))
	}

	return &ChatRepository{
		db:         db,
		cfg:        cfg,
		userClient: userClient,
	}
}

func (r *ChatRepository) IsUserGloballyOnline(ctx context.Context, userID string) (bool, error) {
	if strings.TrimSpace(userID) == "" {
		return false, nil
	}
	entries, err := r.userClient.GetPresenceEntries(ctx, []string{userID})
	if err != nil {
		return false, err
	}
	entry := entries[userID]
	if entry == nil {
		return false, nil
	}
	return entry.State == userv1.PresenceState_PRESENCE_STATE_ONLINE, nil
}

func messageTypeFromString(messageTypeStr string) chatv1.MessageType {
	switch messageTypeStr {
	case "MESSAGE_TYPE_TEXT":
		return chatv1.MessageType_MESSAGE_TYPE_TEXT
	case "MESSAGE_TYPE_IMAGE":
		return chatv1.MessageType_MESSAGE_TYPE_IMAGE
	case "MESSAGE_TYPE_VIDEO":
		return chatv1.MessageType_MESSAGE_TYPE_VIDEO
	case "MESSAGE_TYPE_VIDEO_SHARE":
		return chatv1.MessageType_MESSAGE_TYPE_VIDEO_SHARE
	case "MESSAGE_TYPE_DOCUMENT":
		return chatv1.MessageType_MESSAGE_TYPE_DOCUMENT
	case "MESSAGE_TYPE_LOCATION":
		return chatv1.MessageType_MESSAGE_TYPE_LOCATION
	case "MESSAGE_TYPE_SMART":
		return chatv1.MessageType_MESSAGE_TYPE_SMART
	default:
		return chatv1.MessageType_MESSAGE_TYPE_TEXT
	}
}

func messagePreviewText(content, messageTypeStr string) string {
	trimmed := strings.TrimSpace(content)
	if trimmed != "" {
		return trimmed
	}
	switch messageTypeFromString(messageTypeStr) {
	case chatv1.MessageType_MESSAGE_TYPE_IMAGE:
		return "sent a photo"
	case chatv1.MessageType_MESSAGE_TYPE_VIDEO, chatv1.MessageType_MESSAGE_TYPE_VIDEO_SHARE:
		return "sent a video"
	case chatv1.MessageType_MESSAGE_TYPE_DOCUMENT:
		return "sent a document"
	case chatv1.MessageType_MESSAGE_TYPE_LOCATION:
		return "shared a location"
	case chatv1.MessageType_MESSAGE_TYPE_SMART:
		return "sent an update"
	default:
		return "sent a message"
	}
}

func decodeMediaMetadata(raw []byte) map[string]string {
	if len(raw) == 0 || strings.TrimSpace(string(raw)) == "" || strings.TrimSpace(string(raw)) == "null" {
		return map[string]string{}
	}
	var out map[string]string
	if err := json.Unmarshal(raw, &out); err != nil || out == nil {
		return map[string]string{}
	}
	return out
}

func marshalSmartCard(card *jobv1.WorkflowCard) (string, error) {
	if card == nil {
		return "", nil
	}
	bytes, err := protojson.MarshalOptions{
		UseProtoNames:   true,
		EmitUnpopulated: true,
	}.Marshal(card)
	if err != nil {
		return "", err
	}
	return string(bytes), nil
}

func hydrateSmartCard(msg *chatv1.Message) {
	if msg == nil || msg.MessageType != chatv1.MessageType_MESSAGE_TYPE_SMART {
		return
	}
	payload := strings.TrimSpace(msg.GetSmartMessagePayload())
	if payload == "" {
		return
	}
	card := &jobv1.WorkflowCard{}
	if err := protojson.Unmarshal([]byte(payload), card); err != nil {
		return
	}
	msg.SmartCard = card
	if msg.WorkflowInstanceId == "" {
		msg.WorkflowInstanceId = strings.TrimSpace(card.GetWorkflowInstanceId())
	}
	if msg.SmartProjectionKey == "" {
		msg.SmartProjectionKey = strings.TrimSpace(card.GetProjectionKey())
	}
	if msg.SmartVersion == 0 {
		msg.SmartVersion = card.GetVersion()
	}
}

func (r *ChatRepository) GetConversations(ctx context.Context, userID string, pagination *commonv1.PaginationRequest) ([]*chatv1.Conversation, bool, error) {
	query := `
        SELECT c.id, c.type, c.created_at, c.updated_at, c.job_id,
               COALESCE(cp_data.participants, '[]'::json) AS participants,
               lm.content AS last_message_content,
               lm.message_type AS last_message_type,
               lm.created_at AS last_message_time,
               COALESCE(unread_data.unread_count, 0) AS unread_count
        FROM conversations c
        INNER JOIN conversation_participants cp_me
                ON c.id = cp_me.conversation_id AND cp_me.user_id = $1
        LEFT JOIN LATERAL (
            SELECT json_agg(json_build_object(
                'user_id', cp.user_id,
                'username', cp.username,
                'avatar_url', cp.avatar_url,
                'last_read_at', cp.last_read_at,
                'is_muted', cp.is_muted
            ) ORDER BY cp.user_id) AS participants
            FROM conversation_participants cp
            WHERE cp.conversation_id = c.id
        ) cp_data ON TRUE
        LEFT JOIN LATERAL (
            SELECT m.content, m.message_type, m.created_at
            FROM messages m
            WHERE m.conversation_id = c.id
              AND m.is_deleted = false
              AND (m.visible_to_user_id IS NULL OR m.visible_to_user_id = $1)
            ORDER BY m.created_at DESC, m.id DESC
            LIMIT 1
        ) lm ON TRUE
        LEFT JOIN LATERAL (
            SELECT COUNT(*)::int AS unread_count
            FROM messages m2
            LEFT JOIN message_reads mr ON mr.message_id = m2.id AND mr.user_id = $1
            WHERE m2.conversation_id = c.id
              AND m2.is_deleted = false
              AND m2.sender_id != $1
              AND (m2.visible_to_user_id IS NULL OR m2.visible_to_user_id = $1)
              AND mr.message_id IS NULL
        ) unread_data ON TRUE
        ORDER BY c.updated_at DESC
        LIMIT $2 OFFSET $3
    `

	if pagination == nil {
		pagination = &commonv1.PaginationRequest{Page: 1, PageSize: 20}
	}
	limit := pagination.GetPageSize()
	if limit <= 0 {
		limit = 20 // default page size
	}
	// Performance hard cap to prevent abusive page sizes.
	const maxConversationsPageSize = 100
	if limit > maxConversationsPageSize {
		limit = maxConversationsPageSize
	}
	offset := (pagination.GetPage() - 1) * limit
	if offset < 0 {
		offset = 0
	}
	queryLimit := limit + 1 // fetch one extra to determine HasNext
	rows, err := r.db.Query(ctx, query, userID, queryLimit, offset)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	type convData struct {
		conv             *chatv1.Conversation
		participantsJSON []byte
	}

	var convsData []convData
	var allParticipantIDs []string // Collect all participant IDs for batch fetch

	for rows.Next() {
		var conv chatv1.Conversation
		var participantsJSON []byte
		var lastMsgContent sql.NullString
		var lastMsgType sql.NullString
		var unreadCount int32
		var typeStr string
		var jobIDNull sql.NullString
		var createdAt, updatedAt time.Time
		var lastMsgTime sql.NullTime

		err := rows.Scan(
			&conv.Id, &typeStr, &createdAt, &updatedAt, &jobIDNull,
			&participantsJSON, &lastMsgContent, &lastMsgType, &lastMsgTime, &unreadCount,
		)

		if err != nil {
			return nil, false, err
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
		if jobIDNull.Valid {
			conv.JobId = &jobIDNull.String
		}

		conv.UnreadCount = int32(unreadCount)

		// Set last message preview if available.
		if lastMsgContent.Valid || lastMsgType.Valid {
			conv.LastMessage = &chatv1.Message{
				Content:     messagePreviewText(lastMsgContent.String, lastMsgType.String),
				MessageType: messageTypeFromString(lastMsgType.String),
			}
			if lastMsgTime.Valid {
				conv.LastMessage.CreatedAt = lastMsgTime.Time.UnixMilli()
			}
		}

		// Parse participants JSON and collect IDs
		var participantsData []struct {
			UserID   string `json:"user_id"`
			Username string `json:"username"`
		}
		if err := json.Unmarshal(participantsJSON, &participantsData); err == nil {
			for _, p := range participantsData {
				if p.UserID != userID && p.UserID != "" {
					allParticipantIDs = append(allParticipantIDs, p.UserID)
				}
			}
		}

		convsData = append(convsData, convData{
			conv:             &conv,
			participantsJSON: participantsJSON,
		})
	}

	// Batch fetch all participants from user-service
	participantMap := make(map[string]*client.UserInfo)
	if len(allParticipantIDs) > 0 {
		// Remove duplicates
		uniqueIDs := make(map[string]bool)
		var uniqueParticipantIDs []string
		for _, id := range allParticipantIDs {
			if !uniqueIDs[id] {
				uniqueIDs[id] = true
				uniqueParticipantIDs = append(uniqueParticipantIDs, id)
			}
		}

		// Fetch users in batch (InternalUserService - no user JWT required)
		users, err := r.userClient.GetUsersBatch(ctx, uniqueParticipantIDs)
		if err != nil {
			log.Warn().Err(err).Int("requested", len(uniqueParticipantIDs)).Msg("GetConversations: GetUsersBatch failed, using DB fallback for participant names")
		} else {
			for _, user := range users {
				participantMap[user.ID] = user
			}
			if len(users) < len(uniqueParticipantIDs) {
				log.Warn().Int("requested", len(uniqueParticipantIDs)).Int("fetched", len(users)).Msg("GetUsersBatch returned fewer users than requested, using DB fallback for missing")
			}
		}
	}

	hasNext := len(convsData) > int(limit)
	if hasNext {
		convsData = convsData[:int(limit)]
	}

	// Populate participants with user-service data
	var conversations []*chatv1.Conversation
	for _, cd := range convsData {
		conv := cd.conv
		var participantsData []struct {
			UserID   string `json:"user_id"`
			Username string `json:"username"`
		}
		if err := json.Unmarshal(cd.participantsJSON, &participantsData); err == nil {
			conv.Participants = make([]*chatv1.Participant, 0)
			for _, p := range participantsData {
				if p.UserID == "" {
					continue // never return a participant with empty user_id
				}
				if p.UserID != userID {
					participant := &chatv1.Participant{
						UserId: p.UserID,
					}

					// Use user-service data if available, otherwise fallback to stored username, then user ID (never send empty)
					if userInfo, ok := participantMap[p.UserID]; ok {
						participant.FirstName = userInfo.FirstName
						participant.LastName = userInfo.LastName
						participant.AvatarUrl = userInfo.AvatarURL
						if userInfo.Username != "" {
							participant.Username = userInfo.Username
						} else if p.Username != "" {
							participant.Username = p.Username
						} else {
							participant.Username = p.UserID
						}
					} else if p.Username != "" {
						participant.Username = p.Username
					} else {
						participant.Username = p.UserID
					}

					conv.Participants = append(conv.Participants, participant)
				}
			}
		} else {
			conv.Participants = []*chatv1.Participant{}
		}

		conversations = append(conversations, conv)
	}

	return conversations, hasNext, nil
}

func (r *ChatRepository) GetOrCreateConversation(ctx context.Context, userID, otherUserID string, jobID string) (*chatv1.Conversation, bool, error) {
	userID = strings.TrimSpace(userID)
	otherUserID = strings.TrimSpace(otherUserID)
	jobID = strings.TrimSpace(jobID)
	if userID == "" || otherUserID == "" {
		return nil, false, errors.New("user ids are required")
	}
	if userID == otherUserID {
		return nil, false, errors.New("direct conversations require two different users")
	}

	directUserLow, directUserHigh := canonicalDirectConversationPair(
		userID,
		otherUserID,
	)

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback(ctx)

	var convID string
	err = tx.QueryRow(ctx, `
		SELECT id
		FROM conversations
		WHERE type = 'DIRECT'
		  AND direct_user_low = $1
		  AND direct_user_high = $2
		LIMIT 1
	`, directUserLow, directUserHigh).Scan(&convID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, false, err
	}

	created := false
	if errors.Is(err, pgx.ErrNoRows) {
		insertID := uuid.New().String()
		err = tx.QueryRow(ctx, `
			INSERT INTO conversations (
				id,
				type,
				job_id,
				direct_user_low,
				direct_user_high
			) VALUES ($1, 'DIRECT', $2, $3, $4)
			ON CONFLICT (type, direct_user_low, direct_user_high) DO NOTHING
			RETURNING id
		`, insertID, nullableString(jobID), directUserLow, directUserHigh).Scan(&convID)
		switch {
		case err == nil:
			created = true
		case errors.Is(err, pgx.ErrNoRows):
			if err = tx.QueryRow(ctx, `
				SELECT id
				FROM conversations
				WHERE type = 'DIRECT'
				  AND direct_user_low = $1
				  AND direct_user_high = $2
				LIMIT 1
			`, directUserLow, directUserHigh).Scan(&convID); err != nil {
				return nil, false, err
			}
		default:
			return nil, false, err
		}
	}

	var userUsername, otherUsername string
	userInfo, err := r.userClient.GetUser(ctx, userID)
	if err != nil {
		userUsername = userID
	} else {
		userUsername = userInfo.Username
	}

	otherUserInfo, err := r.userClient.GetUser(ctx, otherUserID)
	if err != nil {
		otherUsername = otherUserID
	} else {
		otherUsername = otherUserInfo.Username
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO conversation_participants (conversation_id, user_id, username)
		VALUES ($1, $2, $3), ($1, $4, $5)
		ON CONFLICT (conversation_id, user_id) DO UPDATE SET
			username = COALESCE(EXCLUDED.username, conversation_participants.username)
	`, convID, userID, nullableString(userUsername), otherUserID, nullableString(otherUsername))
	if err != nil {
		return nil, false, err
	}

	if jobID != "" {
		if _, err = tx.Exec(ctx, `
			UPDATE conversations
			SET job_id = COALESCE(job_id, $2)
			WHERE id = $1
		`, convID, jobID); err != nil {
			return nil, false, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, false, err
	}

	conv, err := r.getConversationByID(ctx, convID, userID)
	return conv, created, err
}

func (r *ChatRepository) getConversationByID(ctx context.Context, convID string, currentUserID string) (*chatv1.Conversation, error) {
	var conv chatv1.Conversation
	var participantsJSON []byte
	var typeStr string
	var jobIDNull sql.NullString
	var createdAt, updatedAt time.Time

	var lastMsgContent sql.NullString
	var lastMsgType sql.NullString
	var lastMsgTime sql.NullTime
	var unreadCount int32

	err := r.db.QueryRow(ctx, `
        SELECT c.id, c.type, c.created_at, c.updated_at, c.job_id,
               COALESCE(cp_data.participants, '[]'::json) AS participants,
               lm.content AS last_message_content,
               lm.message_type AS last_message_type,
               lm.created_at AS last_message_time,
               COALESCE(unread_data.unread_count, 0) AS unread_count
        FROM conversations c
        INNER JOIN conversation_participants cp_me
                ON c.id = cp_me.conversation_id AND cp_me.user_id = $2
        LEFT JOIN LATERAL (
            SELECT json_agg(json_build_object(
                'user_id', cp.user_id,
                'username', cp.username
            ) ORDER BY cp.user_id) AS participants
            FROM conversation_participants cp
            WHERE cp.conversation_id = c.id
        ) cp_data ON TRUE
        LEFT JOIN LATERAL (
            SELECT m.content, m.message_type, m.created_at
            FROM messages m
            WHERE m.conversation_id = c.id
              AND m.is_deleted = false
              AND (m.visible_to_user_id IS NULL OR m.visible_to_user_id = $2)
            ORDER BY m.created_at DESC, m.id DESC
            LIMIT 1
        ) lm ON TRUE
        LEFT JOIN LATERAL (
            SELECT COUNT(*)::int AS unread_count
            FROM messages m2
            LEFT JOIN message_reads mr ON mr.message_id = m2.id AND mr.user_id = $2
            WHERE m2.conversation_id = c.id
              AND m2.is_deleted = false
              AND m2.sender_id != $2
              AND (m2.visible_to_user_id IS NULL OR m2.visible_to_user_id = $2)
              AND mr.message_id IS NULL
        ) unread_data ON TRUE
        WHERE c.id = $1
    `, convID, currentUserID).Scan(
		&conv.Id, &typeStr, &createdAt, &updatedAt, &jobIDNull, &participantsJSON,
		&lastMsgContent, &lastMsgType, &lastMsgTime, &unreadCount,
	)

	if err != nil {
		return nil, err
	}

	// Convert timestamps to Unix milliseconds
	conv.CreatedAt = createdAt.UnixMilli()
	conv.UpdatedAt = updatedAt.UnixMilli()
	conv.UnreadCount = unreadCount

	// Populate last message if available.
	if lastMsgContent.Valid || lastMsgType.Valid {
		conv.LastMessage = &chatv1.Message{
			Content:     messagePreviewText(lastMsgContent.String, lastMsgType.String),
			MessageType: messageTypeFromString(lastMsgType.String),
		}
		if lastMsgTime.Valid {
			conv.LastMessage.CreatedAt = lastMsgTime.Time.UnixMilli()
		}
	}

	// Convert string type to enum
	switch typeStr {
	case "DIRECT":
		conv.Type = chatv1.ConversationType_CONVERSATION_TYPE_DIRECT
	case "GROUP":
		conv.Type = chatv1.ConversationType_CONVERSATION_TYPE_GROUP
	default:
		conv.Type = chatv1.ConversationType_CONVERSATION_TYPE_DIRECT
	}
	if jobIDNull.Valid {
		conv.JobId = &jobIDNull.String
	}

	// Parse participants JSON and collect IDs
	var participantsData []struct {
		UserID   string `json:"user_id"`
		Username string `json:"username"`
	}
	var participantIDs []string
	if err := json.Unmarshal(participantsJSON, &participantsData); err == nil {
		for _, p := range participantsData {
			if p.UserID != "" && p.UserID != currentUserID {
				participantIDs = append(participantIDs, p.UserID)
			}
		}
	}

	// Fetch user info from user-service
	participantMap := make(map[string]*client.UserInfo)
	if len(participantIDs) > 0 {
		users, err := r.userClient.GetUsersBatch(ctx, participantIDs)
		if err != nil {
			log.Warn().Err(err).Int("requested", len(participantIDs)).Msg("getConversationByID: GetUsersBatch failed, using DB fallback for participant names")
		} else {
			for _, user := range users {
				participantMap[user.ID] = user
			}
		}
	}

	// Build participants list
	conv.Participants = make([]*chatv1.Participant, 0)
	for _, p := range participantsData {
		if p.UserID == "" {
			continue // never return a participant with empty user_id
		}
		if p.UserID != currentUserID {
			participant := &chatv1.Participant{
				UserId: p.UserID,
			}

			// Use user-service data if available, otherwise fallback to stored username, then user ID (never send empty)
			if userInfo, ok := participantMap[p.UserID]; ok {
				participant.FirstName = userInfo.FirstName
				participant.LastName = userInfo.LastName
				participant.AvatarUrl = userInfo.AvatarURL
				if userInfo.Username != "" {
					participant.Username = userInfo.Username
				} else if p.Username != "" {
					participant.Username = p.Username
				} else {
					participant.Username = p.UserID
				}
			} else if p.Username != "" {
				participant.Username = p.Username
			} else {
				participant.Username = p.UserID
			}

			conv.Participants = append(conv.Participants, participant)
		}
	}

	return &conv, nil
}

// GetConversationByID is the public wrapper used by the handler and test code.
func (r *ChatRepository) GetConversationByID(ctx context.Context, convID, currentUserID string) (*chatv1.Conversation, error) {
	return r.getConversationByID(ctx, convID, currentUserID)
}

// GetConversationContactIDs returns all distinct user IDs that share at least one
// conversation with userID. Used to scope presence broadcasts so users only receive
// presence events from people they actually chat with.
func (r *ChatRepository) GetConversationContactIDs(ctx context.Context, userID string) ([]string, error) {
	rows, err := r.db.Query(ctx, `
        SELECT DISTINCT cp.user_id
        FROM conversation_participants cp
        WHERE cp.conversation_id IN (
            SELECT conversation_id FROM conversation_participants WHERE user_id = $1
        ) AND cp.user_id != $1
    `, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var uid string
		if err := rows.Scan(&uid); err != nil {
			return nil, err
		}
		if uid != "" {
			ids = append(ids, uid)
		}
	}
	return ids, rows.Err()
}

func (r *ChatRepository) CreateMessage(ctx context.Context, msg *chatv1.Message) error {
	createdAt := time.UnixMilli(msg.CreatedAt)
	updatedAt := time.UnixMilli(msg.UpdatedAt)

	// Handle empty UpdatedAt
	if msg.UpdatedAt == 0 {
		updatedAt = createdAt
	}

	// Handle null media URLs and optional video_share_id
	var mediaURL, mediaThumbnailURL, videoShareID interface{}
	if msg.MediaUrl != "" {
		mediaURL = msg.MediaUrl
	}
	if msg.MediaThumbnailUrl != "" {
		mediaThumbnailURL = msg.MediaThumbnailUrl
	}
	if msg.VideoShareId != "" {
		videoShareID = msg.VideoShareId
	}
	var smartMsgType, smartMsgPayload, jobID interface{}
	if msg.SmartMessageType != "" {
		smartMsgType = msg.SmartMessageType
	}
	if msg.GetSmartCard() != nil && strings.TrimSpace(msg.GetSmartMessagePayload()) == "" {
		payload, err := marshalSmartCard(msg.GetSmartCard())
		if err != nil {
			return err
		}
		msg.SmartMessagePayload = payload
	}
	if msg.SmartMessagePayload != "" {
		smartMsgPayload = msg.SmartMessagePayload
	}
	if msg.JobId != "" {
		jobID = msg.JobId
	}
	var visibleTo interface{}
	if v := strings.TrimSpace(msg.GetVisibleToUserId()); v != "" {
		visibleTo = v
	}
	var workflowInstanceID, smartProjectionKey interface{}
	if v := strings.TrimSpace(msg.GetWorkflowInstanceId()); v != "" {
		workflowInstanceID = v
	}
	if v := strings.TrimSpace(msg.GetSmartProjectionKey()); v != "" {
		smartProjectionKey = v
	}
	mediaMetadata := msg.GetMediaMetadata()
	if mediaMetadata == nil {
		mediaMetadata = map[string]string{}
	}
	mediaMetadataJSON, err := json.Marshal(mediaMetadata)
	if err != nil {
		return err
	}

	_, err = r.db.Exec(ctx, `
        INSERT INTO messages (
            id, conversation_id, sender_id, content, message_type,
            media_url, media_thumbnail_url, video_share_id,
            media_metadata, smart_message_type, smart_message_payload, job_id, visible_to_user_id,
            workflow_instance_id, smart_projection_key, smart_version,
            created_at, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
    `, msg.Id, msg.ConversationId, msg.SenderId, msg.Content,
		msg.MessageType.String(), mediaURL, mediaThumbnailURL, videoShareID,
		mediaMetadataJSON, smartMsgType, smartMsgPayload, jobID, visibleTo,
		workflowInstanceID, smartProjectionKey, msg.GetSmartVersion(), createdAt, updatedAt)
	return err
}

func (r *ChatRepository) GetMessages(ctx context.Context, convID, viewerUserID string, pagination *commonv1.PaginationRequest) ([]*chatv1.Message, bool, error) {
	query := `
        SELECT m.id, m.conversation_id, m.sender_id, m.content, m.message_type,
               m.media_url, m.media_thumbnail_url, m.video_share_id,
               m.media_metadata, m.smart_message_type, m.smart_message_payload, m.job_id, m.visible_to_user_id,
               m.workflow_instance_id, m.smart_projection_key, m.smart_version,
               m.created_at, m.updated_at,
               COALESCE(array_agg(DISTINCT mr.user_id) FILTER (WHERE mr.user_id IS NOT NULL), ARRAY[]::text[]) as read_by
        FROM messages m
        LEFT JOIN message_reads mr ON m.id = mr.message_id
        WHERE m.conversation_id = $1 AND m.is_deleted = false
          AND (m.visible_to_user_id IS NULL OR m.visible_to_user_id = $4)
        GROUP BY m.id, m.conversation_id, m.sender_id, m.content, m.message_type,
                 m.media_url, m.media_thumbnail_url, m.video_share_id,
                 m.media_metadata, m.smart_message_type, m.smart_message_payload, m.job_id, m.visible_to_user_id,
                 m.workflow_instance_id, m.smart_projection_key, m.smart_version,
                 m.created_at, m.updated_at
        ORDER BY m.created_at DESC
        LIMIT $2 OFFSET $3
    `

	if pagination == nil {
		pagination = &commonv1.PaginationRequest{Page: 1, PageSize: 50}
	}
	limit := pagination.GetPageSize()
	if limit <= 0 {
		limit = 50 // default page size for messages
	}
	// Performance hard cap to prevent abusive page sizes.
	const maxMessagesPageSize = 100
	if limit > maxMessagesPageSize {
		limit = maxMessagesPageSize
	}
	offset := (pagination.GetPage() - 1) * limit
	if offset < 0 {
		offset = 0
	}
	queryLimit := limit + 1 // fetch one extra to determine HasNext
	rows, err := r.db.Query(ctx, query, convID, queryLimit, offset, viewerUserID)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	var messages []*chatv1.Message
	var senderIDs []string // Collect sender IDs for batch fetch

	for rows.Next() {
		var msg chatv1.Message
		var readBy []string
		var messageTypeStr string
		var createdAt, updatedAt time.Time
		var mediaUrl, mediaThumbnailUrl, videoShareID sql.NullString
		var mediaMetadataRaw []byte
		var smartMsgType, smartMsgPayload, jobID sql.NullString
		var visibleTo sql.NullString
		var workflowInstanceID, smartProjectionKey sql.NullString
		var smartVersion sql.NullInt64
		var content sql.NullString

		err := rows.Scan(&msg.Id, &msg.ConversationId, &msg.SenderId,
			&content, &messageTypeStr, &mediaUrl,
			&mediaThumbnailUrl, &videoShareID, &mediaMetadataRaw,
			&smartMsgType, &smartMsgPayload, &jobID, &visibleTo,
			&workflowInstanceID, &smartProjectionKey, &smartVersion,
			&createdAt, &updatedAt, &readBy)
		if err != nil {
			return nil, false, err
		}

		// Collect sender ID
		if msg.SenderId != "" {
			senderIDs = append(senderIDs, msg.SenderId)
		}

		// Handle nullable content
		if content.Valid {
			msg.Content = content.String
		}

		// Handle nullable media URLs and video_share_id
		if mediaUrl.Valid {
			msg.MediaUrl = mediaUrl.String
		}
		if mediaThumbnailUrl.Valid {
			msg.MediaThumbnailUrl = mediaThumbnailUrl.String
		}
		if videoShareID.Valid {
			msg.VideoShareId = videoShareID.String
		}
		msg.MediaMetadata = decodeMediaMetadata(mediaMetadataRaw)
		if smartMsgType.Valid {
			msg.SmartMessageType = smartMsgType.String
		}
		if smartMsgPayload.Valid {
			msg.SmartMessagePayload = smartMsgPayload.String
		}
		if jobID.Valid {
			msg.JobId = jobID.String
		}
		if visibleTo.Valid && strings.TrimSpace(visibleTo.String) != "" {
			v := strings.TrimSpace(visibleTo.String)
			msg.VisibleToUserId = &v
		}
		if workflowInstanceID.Valid {
			msg.WorkflowInstanceId = workflowInstanceID.String
		}
		if smartProjectionKey.Valid {
			msg.SmartProjectionKey = smartProjectionKey.String
		}
		if smartVersion.Valid {
			msg.SmartVersion = smartVersion.Int64
		}

		msg.MessageType = messageTypeFromString(messageTypeStr)

		// Convert timestamps to Unix milliseconds
		msg.CreatedAt = createdAt.UnixMilli()
		msg.UpdatedAt = updatedAt.UnixMilli()

		msg.ReadBy = readBy
		hydrateSmartCard(&msg)
		messages = append(messages, &msg)
	}

	hasNext := len(messages) > int(limit)
	if hasNext {
		messages = messages[:int(limit)]
	}

	// Batch fetch sender info from user-service
	senderMap := make(map[string]*client.UserInfo)
	if len(senderIDs) > 0 {
		// Remove duplicates
		uniqueIDs := make(map[string]bool)
		var uniqueSenderIDs []string
		for _, id := range senderIDs {
			if !uniqueIDs[id] {
				uniqueIDs[id] = true
				uniqueSenderIDs = append(uniqueSenderIDs, id)
			}
		}

		// Fetch users in batch
		users, err := r.userClient.GetUsersBatch(ctx, uniqueSenderIDs)
		if err != nil {
			log.Warn().Err(err).Int("requested", len(uniqueSenderIDs)).Msg("GetMessages: GetUsersBatch failed, sender display will use ID fallback")
		} else {
			for _, user := range users {
				senderMap[user.ID] = user
			}
		}
	}

	// Populate sender info
	for _, msg := range messages {
		if userInfo, ok := senderMap[msg.SenderId]; ok {
			msg.Sender = &chatv1.UserSummary{
				Id:       msg.SenderId,
				Username: userInfo.Username,
			}
		} else {
			// Fallback to sender ID if user not found
			msg.Sender = &chatv1.UserSummary{
				Id:       msg.SenderId,
				Username: msg.SenderId,
			}
		}
	}

	return messages, hasNext, nil
}

// UpdateSmartMessagePayloadMerge shallow-merges mergeJSON into smart_message_payload for a SMART row.
func (r *ChatRepository) UpdateSmartMessagePayloadMerge(ctx context.Context, conversationID, messageID, mergeJSON string) error {
	var probe map[string]interface{}
	if err := json.Unmarshal([]byte(mergeJSON), &probe); err != nil {
		return fmt.Errorf("merge_json must be valid JSON: %w", err)
	}
	if probe == nil {
		return errors.New("merge_json must be a JSON object")
	}

	cmd, err := r.db.Exec(ctx, `
		UPDATE messages SET
			smart_message_payload = COALESCE(smart_message_payload, '{}'::jsonb) || $1::jsonb,
			updated_at = NOW()
		WHERE id = $2::uuid AND conversation_id = $3::uuid
		  AND is_deleted = false
		  AND message_type = 'MESSAGE_TYPE_SMART'
	`, mergeJSON, messageID, conversationID)
	if err != nil {
		return err
	}
	if cmd.RowsAffected() == 0 {
		return ErrSmartMessagePayloadUpdateNotFound
	}
	return nil
}

// GetMessageByID returns a single message with read_by and sender summary (no visibility filter; internal use).
func (r *ChatRepository) GetMessageByID(ctx context.Context, conversationID, messageID string) (*chatv1.Message, error) {
	row := r.db.QueryRow(ctx, `
		SELECT m.id, m.conversation_id, m.sender_id, m.content, m.message_type,
		       m.media_url, m.media_thumbnail_url, m.video_share_id,
		       m.media_metadata, m.smart_message_type, m.smart_message_payload, m.job_id, m.visible_to_user_id,
		       m.workflow_instance_id, m.smart_projection_key, m.smart_version,
		       m.created_at, m.updated_at,
		       COALESCE(array_agg(DISTINCT mr.user_id) FILTER (WHERE mr.user_id IS NOT NULL), ARRAY[]::text[]) as read_by
		FROM messages m
		LEFT JOIN message_reads mr ON m.id = mr.message_id
		WHERE m.id = $1::uuid AND m.conversation_id = $2::uuid AND m.is_deleted = false
		GROUP BY m.id, m.conversation_id, m.sender_id, m.content, m.message_type,
		         m.media_url, m.media_thumbnail_url, m.video_share_id, m.media_metadata,
		         m.smart_message_type, m.smart_message_payload, m.job_id, m.visible_to_user_id,
		         m.workflow_instance_id, m.smart_projection_key, m.smart_version,
		         m.created_at, m.updated_at
	`, messageID, conversationID)

	var msg chatv1.Message
	var readBy []string
	var messageTypeStr string
	var createdAt, updatedAt time.Time
	var mediaURL, mediaThumbnailURL, videoShareID sql.NullString
	var mediaMetadataRaw []byte
	var smartMsgType, smartMsgPayload, jobID sql.NullString
	var visibleTo sql.NullString
	var workflowInstanceID, smartProjectionKey sql.NullString
	var smartVersion sql.NullInt64
	var content sql.NullString

	if err := row.Scan(&msg.Id, &msg.ConversationId, &msg.SenderId,
		&content, &messageTypeStr, &mediaURL,
		&mediaThumbnailURL, &videoShareID, &mediaMetadataRaw,
		&smartMsgType, &smartMsgPayload, &jobID, &visibleTo,
		&workflowInstanceID, &smartProjectionKey, &smartVersion,
		&createdAt, &updatedAt, &readBy); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}

	if content.Valid {
		msg.Content = content.String
	}
	if mediaURL.Valid {
		msg.MediaUrl = mediaURL.String
	}
	if mediaThumbnailURL.Valid {
		msg.MediaThumbnailUrl = mediaThumbnailURL.String
	}
	if videoShareID.Valid {
		msg.VideoShareId = videoShareID.String
	}
	msg.MediaMetadata = decodeMediaMetadata(mediaMetadataRaw)
	if smartMsgType.Valid {
		msg.SmartMessageType = smartMsgType.String
	}
	if smartMsgPayload.Valid {
		msg.SmartMessagePayload = smartMsgPayload.String
	}
	if jobID.Valid {
		msg.JobId = jobID.String
	}
	if visibleTo.Valid && strings.TrimSpace(visibleTo.String) != "" {
		v := strings.TrimSpace(visibleTo.String)
		msg.VisibleToUserId = &v
	}
	if workflowInstanceID.Valid {
		msg.WorkflowInstanceId = workflowInstanceID.String
	}
	if smartProjectionKey.Valid {
		msg.SmartProjectionKey = smartProjectionKey.String
	}
	if smartVersion.Valid {
		msg.SmartVersion = smartVersion.Int64
	}

	msg.MessageType = messageTypeFromString(messageTypeStr)

	msg.CreatedAt = createdAt.UnixMilli()
	msg.UpdatedAt = updatedAt.UnixMilli()
	msg.ReadBy = readBy
	hydrateSmartCard(&msg)

	if userInfo, err := r.userClient.GetUser(ctx, msg.SenderId); err == nil && userInfo != nil {
		msg.Sender = &chatv1.UserSummary{
			Id:       msg.SenderId,
			Username: userInfo.Username,
		}
	} else {
		msg.Sender = &chatv1.UserSummary{Id: msg.SenderId, Username: msg.SenderId}
	}

	return &msg, nil
}

func (r *ChatRepository) UpsertSmartCardMessage(ctx context.Context, msg *chatv1.Message) (*chatv1.Message, bool, error) {
	if msg == nil {
		return nil, false, errors.New("message is required")
	}
	if strings.TrimSpace(msg.GetConversationId()) == "" {
		return nil, false, errors.New("conversation_id is required")
	}
	if strings.TrimSpace(msg.GetSmartProjectionKey()) == "" {
		return nil, false, errors.New("smart_projection_key is required")
	}
	if msg.GetSmartCard() == nil {
		return nil, false, errors.New("smart_card is required")
	}
	if strings.TrimSpace(msg.GetWorkflowInstanceId()) == "" {
		return nil, false, errors.New("workflow_instance_id is required")
	}
	if msg.GetSmartVersion() <= 0 {
		if msg.GetSmartCard().GetVersion() > 0 {
			msg.SmartVersion = msg.GetSmartCard().GetVersion()
		} else {
			return nil, false, errors.New("smart_version is required")
		}
	}
	if card := msg.GetSmartCard(); card != nil {
		if card.GetVersion() > 0 && card.GetVersion() != msg.GetSmartVersion() {
			return nil, false, errors.New("smart_version must match smart_card.version")
		}
		if cardWorkflowID := strings.TrimSpace(card.GetWorkflowInstanceId()); cardWorkflowID != "" && cardWorkflowID != strings.TrimSpace(msg.GetWorkflowInstanceId()) {
			return nil, false, errors.New("workflow_instance_id must match smart_card.workflow_instance_id")
		}
		if cardProjectionKey := strings.TrimSpace(card.GetProjectionKey()); cardProjectionKey != "" && cardProjectionKey != strings.TrimSpace(msg.GetSmartProjectionKey()) {
			return nil, false, errors.New("smart_projection_key must match smart_card.projection_key")
		}
		if cardJobID := strings.TrimSpace(card.GetJobId()); cardJobID != "" && strings.TrimSpace(msg.GetJobId()) != "" && cardJobID != strings.TrimSpace(msg.GetJobId()) {
			return nil, false, errors.New("job_id must match smart_card.job_id")
		}
	}
	payload, err := marshalSmartCard(msg.GetSmartCard())
	if err != nil {
		return nil, false, err
	}
	msg.MessageType = chatv1.MessageType_MESSAGE_TYPE_SMART
	msg.SmartMessagePayload = payload

	createdAt := time.UnixMilli(msg.CreatedAt)
	updatedAt := time.UnixMilli(msg.UpdatedAt)
	if msg.CreatedAt == 0 {
		createdAt = time.Now().UTC()
	}
	if msg.UpdatedAt == 0 {
		updatedAt = createdAt
	}

	var visibleTo interface{}
	if v := strings.TrimSpace(msg.GetVisibleToUserId()); v != "" {
		visibleTo = v
	}
	var jobID interface{}
	if v := strings.TrimSpace(msg.GetJobId()); v != "" {
		jobID = v
	}

	mediaMetadataJSON, err := json.Marshal(map[string]string{})
	if err != nil {
		return nil, false, err
	}

	var appliedMessageID string
	if visibleTo != nil {
		err = r.db.QueryRow(ctx, `
			INSERT INTO messages (
				id, conversation_id, sender_id, content, message_type, media_metadata,
				smart_message_type, smart_message_payload, job_id, visible_to_user_id,
				workflow_instance_id, smart_projection_key, smart_version,
				created_at, updated_at
			) VALUES ($1, $2, $3, '', $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
			ON CONFLICT (conversation_id, smart_projection_key, visible_to_user_id)
			WHERE smart_projection_key IS NOT NULL AND visible_to_user_id IS NOT NULL
			DO UPDATE SET
				smart_message_payload = EXCLUDED.smart_message_payload,
				smart_version = EXCLUDED.smart_version,
				workflow_instance_id = EXCLUDED.workflow_instance_id,
				job_id = EXCLUDED.job_id,
				sender_id = EXCLUDED.sender_id,
				smart_message_type = EXCLUDED.smart_message_type,
				updated_at = EXCLUDED.updated_at
			WHERE COALESCE(messages.smart_version, 0) < EXCLUDED.smart_version
			   OR messages.smart_message_payload IS DISTINCT FROM EXCLUDED.smart_message_payload
			   OR messages.smart_message_type IS DISTINCT FROM EXCLUDED.smart_message_type
			   OR messages.sender_id IS DISTINCT FROM EXCLUDED.sender_id
			   OR messages.job_id IS DISTINCT FROM EXCLUDED.job_id
			   OR messages.workflow_instance_id IS DISTINCT FROM EXCLUDED.workflow_instance_id
			RETURNING id
		`, msg.Id, msg.ConversationId, msg.SenderId, msg.MessageType.String(), mediaMetadataJSON,
			msg.GetSmartMessageType(), msg.GetSmartMessagePayload(), jobID, visibleTo,
			msg.GetWorkflowInstanceId(), msg.GetSmartProjectionKey(), msg.GetSmartVersion(), createdAt, updatedAt).Scan(&appliedMessageID)
	} else {
		err = r.db.QueryRow(ctx, `
			INSERT INTO messages (
				id, conversation_id, sender_id, content, message_type, media_metadata,
				smart_message_type, smart_message_payload, job_id,
				workflow_instance_id, smart_projection_key, smart_version,
				created_at, updated_at
			) VALUES ($1, $2, $3, '', $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
			ON CONFLICT (conversation_id, smart_projection_key)
			WHERE smart_projection_key IS NOT NULL AND visible_to_user_id IS NULL
			DO UPDATE SET
				smart_message_payload = EXCLUDED.smart_message_payload,
				smart_version = EXCLUDED.smart_version,
				workflow_instance_id = EXCLUDED.workflow_instance_id,
				job_id = EXCLUDED.job_id,
				sender_id = EXCLUDED.sender_id,
				smart_message_type = EXCLUDED.smart_message_type,
				updated_at = EXCLUDED.updated_at
			WHERE COALESCE(messages.smart_version, 0) < EXCLUDED.smart_version
			   OR messages.smart_message_payload IS DISTINCT FROM EXCLUDED.smart_message_payload
			   OR messages.smart_message_type IS DISTINCT FROM EXCLUDED.smart_message_type
			   OR messages.sender_id IS DISTINCT FROM EXCLUDED.sender_id
			   OR messages.job_id IS DISTINCT FROM EXCLUDED.job_id
			   OR messages.workflow_instance_id IS DISTINCT FROM EXCLUDED.workflow_instance_id
			RETURNING id
		`, msg.Id, msg.ConversationId, msg.SenderId, msg.MessageType.String(), mediaMetadataJSON,
			msg.GetSmartMessageType(), msg.GetSmartMessagePayload(), jobID,
			msg.GetWorkflowInstanceId(), msg.GetSmartProjectionKey(), msg.GetSmartVersion(), createdAt, updatedAt).Scan(&appliedMessageID)
	}
	applied := true
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			return nil, false, err
		}
		applied = false
	}
	stored, loadErr := r.GetMessageByProjectionKey(ctx, msg.ConversationId, msg.GetSmartProjectionKey(), msg.GetVisibleToUserId())
	if loadErr != nil {
		return nil, false, loadErr
	}
	if stored == nil {
		return nil, false, pgx.ErrNoRows
	}
	return stored, applied, nil
}

func (r *ChatRepository) GetMessageByProjectionKey(ctx context.Context, conversationID, projectionKey, visibleToUserID string) (*chatv1.Message, error) {
	query := `
		SELECT m.id, m.conversation_id, m.sender_id, m.content, m.message_type,
		       m.media_url, m.media_thumbnail_url, m.video_share_id,
		       m.media_metadata, m.smart_message_type, m.smart_message_payload, m.job_id, m.visible_to_user_id,
		       m.workflow_instance_id, m.smart_projection_key, m.smart_version,
		       m.created_at, m.updated_at,
		       COALESCE(array_agg(DISTINCT mr.user_id) FILTER (WHERE mr.user_id IS NOT NULL), ARRAY[]::text[]) as read_by
		FROM messages m
		LEFT JOIN message_reads mr ON m.id = mr.message_id
		WHERE m.conversation_id = $1::uuid
		  AND m.smart_projection_key = $2
	`
	args := []interface{}{conversationID, projectionKey}
	if strings.TrimSpace(visibleToUserID) == "" {
		query += ` AND m.visible_to_user_id IS NULL`
	} else {
		query += ` AND m.visible_to_user_id = $3::uuid`
		args = append(args, visibleToUserID)
	}
	query += `
		GROUP BY m.id, m.conversation_id, m.sender_id, m.content, m.message_type,
		         m.media_url, m.media_thumbnail_url, m.video_share_id, m.media_metadata,
		         m.smart_message_type, m.smart_message_payload, m.job_id, m.visible_to_user_id,
		         m.workflow_instance_id, m.smart_projection_key, m.smart_version,
		         m.created_at, m.updated_at
		ORDER BY m.updated_at DESC
		LIMIT 1
	`

	row := r.db.QueryRow(ctx, query, args...)
	var msg chatv1.Message
	var readBy []string
	var messageTypeStr string
	var createdAt, updatedAt time.Time
	var mediaURL, mediaThumbnailURL, videoShareID sql.NullString
	var mediaMetadataRaw []byte
	var smartMsgType, smartMsgPayload, jobID sql.NullString
	var visibleTo, workflowInstanceID, smartProjectionKey sql.NullString
	var smartVersion sql.NullInt64
	var content sql.NullString

	if err := row.Scan(&msg.Id, &msg.ConversationId, &msg.SenderId,
		&content, &messageTypeStr, &mediaURL,
		&mediaThumbnailURL, &videoShareID, &mediaMetadataRaw,
		&smartMsgType, &smartMsgPayload, &jobID, &visibleTo,
		&workflowInstanceID, &smartProjectionKey, &smartVersion,
		&createdAt, &updatedAt, &readBy); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	if content.Valid {
		msg.Content = content.String
	}
	if mediaURL.Valid {
		msg.MediaUrl = mediaURL.String
	}
	if mediaThumbnailURL.Valid {
		msg.MediaThumbnailUrl = mediaThumbnailURL.String
	}
	if videoShareID.Valid {
		msg.VideoShareId = videoShareID.String
	}
	msg.MediaMetadata = decodeMediaMetadata(mediaMetadataRaw)
	if smartMsgType.Valid {
		msg.SmartMessageType = smartMsgType.String
	}
	if smartMsgPayload.Valid {
		msg.SmartMessagePayload = smartMsgPayload.String
	}
	if jobID.Valid {
		msg.JobId = jobID.String
	}
	if visibleTo.Valid && strings.TrimSpace(visibleTo.String) != "" {
		v := strings.TrimSpace(visibleTo.String)
		msg.VisibleToUserId = &v
	}
	if workflowInstanceID.Valid {
		msg.WorkflowInstanceId = workflowInstanceID.String
	}
	if smartProjectionKey.Valid {
		msg.SmartProjectionKey = smartProjectionKey.String
	}
	if smartVersion.Valid {
		msg.SmartVersion = smartVersion.Int64
	}
	msg.MessageType = messageTypeFromString(messageTypeStr)
	msg.CreatedAt = createdAt.UnixMilli()
	msg.UpdatedAt = updatedAt.UnixMilli()
	msg.ReadBy = readBy
	hydrateSmartCard(&msg)
	if userInfo, err := r.userClient.GetUser(ctx, msg.SenderId); err == nil && userInfo != nil {
		msg.Sender = &chatv1.UserSummary{Id: msg.SenderId, Username: userInfo.Username}
	} else {
		msg.Sender = &chatv1.UserSummary{Id: msg.SenderId, Username: msg.SenderId}
	}
	return &msg, nil
}

func (r *ChatRepository) ListConversationSharedVideos(
	ctx context.Context,
	convID string,
	pagination *commonv1.PaginationRequest,
	pivotVideoID string,
) ([]SharedVideoItem, bool, error) {
	if pagination == nil {
		pagination = &commonv1.PaginationRequest{Page: 1, PageSize: 20}
	}
	limit := pagination.GetPageSize()
	if limit <= 0 {
		limit = 20
	}
	const maxSharedVideosPageSize = 100
	if limit > maxSharedVideosPageSize {
		limit = maxSharedVideosPageSize
	}
	offset := (pagination.GetPage() - 1) * limit
	if offset < 0 {
		offset = 0
	}
	queryLimit := limit + 1

	// Deduplicate by video_share_id per conversation using latest message timestamp.
	// Optional pivotVideoID is prioritized on first page without changing overall ordering guarantees.
	query := `
		WITH dedup AS (
			SELECT
				m.video_share_id,
				MAX(m.created_at) AS shared_at,
				(array_agg(m.sender_id ORDER BY m.created_at DESC))[1] AS shared_by_user_id
			FROM messages m
			WHERE m.conversation_id = $1::uuid
			  AND m.is_deleted = false
			  AND m.message_type = 'MESSAGE_TYPE_VIDEO_SHARE'
			  AND m.video_share_id IS NOT NULL
			  AND m.video_share_id <> ''
			GROUP BY m.video_share_id
		)
		SELECT
			d.video_share_id,
			d.shared_by_user_id,
			d.shared_at
		FROM dedup d
		ORDER BY
			CASE WHEN $4 <> '' AND d.video_share_id = $4 THEN 0 ELSE 1 END ASC,
			d.shared_at DESC
		LIMIT $2 OFFSET $3
	`

	rows, err := r.db.Query(ctx, query, convID, queryLimit, offset, pivotVideoID)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	items := make([]SharedVideoItem, 0, limit)
	for rows.Next() {
		var videoID, sharedByUserID string
		var sharedAt time.Time
		if err := rows.Scan(&videoID, &sharedByUserID, &sharedAt); err != nil {
			return nil, false, err
		}
		items = append(items, SharedVideoItem{
			VideoID:        videoID,
			SharedByUserID: sharedByUserID,
			SharedAtMs:     sharedAt.UnixMilli(),
		})
	}
	hasNext := len(items) > int(limit)
	if hasNext {
		items = items[:int(limit)]
	}
	return items, hasNext, nil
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

// IsParticipant returns true if userID is a participant of the conversation.
func (r *ChatRepository) IsParticipant(ctx context.Context, convID, userID string) (bool, error) {
	var exists int
	err := r.db.QueryRow(ctx, `
		SELECT 1 FROM conversation_participants
		WHERE conversation_id = $1::uuid AND user_id = $2
		LIMIT 1
	`, convID, userID).Scan(&exists)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return exists == 1, nil
}

// GetConversationIDByMessageID returns the conversation ID for a message, or empty string if not found.
func (r *ChatRepository) GetConversationIDByMessageID(ctx context.Context, messageID string) (string, error) {
	var convID string
	err := r.db.QueryRow(ctx, `
		SELECT conversation_id FROM messages WHERE id = $1::uuid LIMIT 1
	`, messageID).Scan(&convID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return convID, nil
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
			  AND (m.visible_to_user_id IS NULL OR m.visible_to_user_id = $2)
			  AND mr.message_id IS NULL
		`, convID, userID)
		if err != nil {
			return 0, err
		}
		count = int(result.RowsAffected())
	} else {
		// Mark unread inbound messages up to (and including) the target message's created_at.
		// This enables efficient scroll/viewport-based read marking without per-message RPCs.
		result, err := r.db.Exec(ctx, `
			WITH target AS (
				SELECT created_at
				FROM messages
				WHERE id = $2::uuid AND conversation_id = $1::uuid
				LIMIT 1
			)
			INSERT INTO message_reads (message_id, user_id)
			SELECT m.id, $3
			FROM messages m
			JOIN target t ON true
			LEFT JOIN message_reads mr ON mr.message_id = m.id AND mr.user_id = $3
			WHERE m.conversation_id = $1::uuid
			  AND m.is_deleted = false
			  AND m.sender_id != $3
			  AND (m.visible_to_user_id IS NULL OR m.visible_to_user_id = $3)
			  AND m.created_at <= t.created_at
			  AND mr.message_id IS NULL
		`, convID, msgID, userID)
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

// CreateOrUpdateUser removed - users are managed by user-service
// UpdateUserOnlineStatus removed - online status is managed in Redis via ChatService

func (r *ChatRepository) SearchUsers(ctx context.Context, query string, limit int32, excludeUserID string) ([]map[string]interface{}, error) {
	// Use user-service to search users
	users, _, err := r.userClient.SearchUsers(ctx, query, int(limit), 0)
	if err != nil {
		return nil, fmt.Errorf("failed to search users: %w", err)
	}

	result := make([]map[string]interface{}, 0)
	for _, user := range users {
		// Skip excluded user
		if user.ID == excludeUserID {
			continue
		}

		userMap := map[string]interface{}{
			"id":       user.ID,
			"username": user.Username,
		}

		if user.AvatarURL != "" {
			userMap["avatar_url"] = user.AvatarURL
		} else {
			userMap["avatar_url"] = nil
		}

		// Note: is_online is managed separately in Redis, not from user-service
		// If needed, can be fetched from ChatService.GetUserOnlineStatus()

		result = append(result, userMap)
	}

	return result, nil
}

func (r *ChatRepository) GetUserByID(ctx context.Context, userID string) (*map[string]interface{}, error) {
	// Use user-service to get user
	userInfo, err := r.userClient.GetUser(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("failed to get user: %w", err)
	}

	user := map[string]interface{}{
		"id":       userInfo.ID,
		"username": userInfo.Username,
	}
	displayName := strings.TrimSpace(strings.TrimSpace(userInfo.FirstName) + " " + strings.TrimSpace(userInfo.LastName))
	if displayName == "" {
		displayName = userInfo.Username
	}
	if displayName != "" {
		user["display_name"] = displayName
	}

	if userInfo.AvatarURL != "" {
		user["avatar_url"] = userInfo.AvatarURL
	} else {
		user["avatar_url"] = nil
	}

	// Note: is_online is managed separately in Redis, not from user-service
	// If needed, can be fetched from ChatService.GetUserOnlineStatus()

	return &user, nil
}

// SetUserOffline removed - online status is managed in Redis via ChatService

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
		SELECT m.conversation_id, COUNT(*) as unread_count
		FROM messages m
		LEFT JOIN message_reads mr ON mr.message_id = m.id AND mr.user_id = $1
		INNER JOIN conversation_participants cp ON cp.conversation_id = m.conversation_id AND cp.user_id = $1
		WHERE m.is_deleted = false 
		  AND m.sender_id != $1
		  AND (m.visible_to_user_id IS NULL OR m.visible_to_user_id = $1)
		  AND mr.message_id IS NULL
		GROUP BY m.conversation_id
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

// DeleteConversation soft-deletes a conversation for a user by removing them from participants.
// If no participants remain, the conversation is marked as deleted.
func (r *ChatRepository) DeleteConversation(ctx context.Context, conversationID, userID string) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	// Remove user from conversation participants
	result, err := tx.Exec(ctx, `
		DELETE FROM conversation_participants 
		WHERE conversation_id = $1::uuid AND user_id = $2
	`, conversationID, userID)
	if err != nil {
		return err
	}

	if result.RowsAffected() == 0 {
		return fmt.Errorf("conversation not found or user not a participant")
	}

	// Check if any participants remain
	var remainingCount int
	err = tx.QueryRow(ctx, `
		SELECT COUNT(*) FROM conversation_participants 
		WHERE conversation_id = $1::uuid
	`, conversationID).Scan(&remainingCount)
	if err != nil {
		return err
	}

	// If no participants remain, soft-delete the conversation and its messages
	if remainingCount == 0 {
		_, err = tx.Exec(ctx, `
			UPDATE messages SET is_deleted = true, updated_at = NOW() 
			WHERE conversation_id = $1::uuid
		`, conversationID)
		if err != nil {
			return err
		}

		_, err = tx.Exec(ctx, `
			DELETE FROM conversations WHERE id = $1::uuid
		`, conversationID)
		if err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

func (r *ChatRepository) Close() {
	r.db.Close()
}

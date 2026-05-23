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
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	userv1 "git.xsenth.com/neosenth/vihi-gen-go/user/v1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog/log"
	"google.golang.org/protobuf/encoding/protojson"
)

type ChatRepository struct {
	db         *pgxpool.Pool
	cfg        *config.Config
	userClient *client.UserClient
}

type SharedContentItem struct {
	ContentID      string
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

func (r *ChatRepository) BeginTx(ctx context.Context) (pgx.Tx, error) {
	return r.db.Begin(ctx)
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

func (r *ChatRepository) IsBlockedEither(ctx context.Context, userID, otherUserID string) (bool, error) {
	if r.userClient == nil {
		return false, nil
	}
	return r.userClient.GetBlockStatus(ctx, strings.TrimSpace(userID), strings.TrimSpace(otherUserID))
}

func (r *ChatRepository) GetBlockedParticipantMap(ctx context.Context, userID string, participantIDs []string) (map[string]bool, error) {
	if r.userClient == nil || len(participantIDs) == 0 {
		return map[string]bool{}, nil
	}
	targets := make([]string, 0, len(participantIDs))
	for _, participantID := range participantIDs {
		participantID = strings.TrimSpace(participantID)
		if participantID == "" || participantID == strings.TrimSpace(userID) {
			continue
		}
		targets = append(targets, participantID)
	}
	return r.userClient.BatchGetBlockStatuses(ctx, strings.TrimSpace(userID), targets)
}

func messageTypeFromString(messageTypeStr string) chatv1.MessageType {
	switch messageTypeStr {
	case "MESSAGE_TYPE_TEXT":
		return chatv1.MessageType_MESSAGE_TYPE_TEXT
	case "MESSAGE_TYPE_IMAGE":
		return chatv1.MessageType_MESSAGE_TYPE_IMAGE
	case "MESSAGE_TYPE_VIDEO":
		return chatv1.MessageType_MESSAGE_TYPE_VIDEO
	case "MESSAGE_TYPE_CONTENT_SHARE":
		return chatv1.MessageType_MESSAGE_TYPE_CONTENT_SHARE
	case "MESSAGE_TYPE_PROFILE_SHARE":
		return chatv1.MessageType_MESSAGE_TYPE_PROFILE_SHARE
	case "MESSAGE_TYPE_DOCUMENT":
		return chatv1.MessageType_MESSAGE_TYPE_DOCUMENT
	case "MESSAGE_TYPE_LOCATION":
		return chatv1.MessageType_MESSAGE_TYPE_LOCATION
	case "MESSAGE_TYPE_WORKFLOW_EVENT":
		return chatv1.MessageType_MESSAGE_TYPE_WORKFLOW_EVENT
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
	case chatv1.MessageType_MESSAGE_TYPE_VIDEO, chatv1.MessageType_MESSAGE_TYPE_CONTENT_SHARE:
		return "sent a video"
	case chatv1.MessageType_MESSAGE_TYPE_PROFILE_SHARE:
		return "shared a profile"
	case chatv1.MessageType_MESSAGE_TYPE_DOCUMENT:
		return "sent a document"
	case chatv1.MessageType_MESSAGE_TYPE_LOCATION:
		return "shared a location"
	case chatv1.MessageType_MESSAGE_TYPE_WORKFLOW_EVENT:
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

func marshalWorkflowCardSnapshot(card *gigv1.WorkflowCard) (string, error) {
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

func hydrateWorkflowCardSnapshot(msg *chatv1.Message, payload string) {
	if msg == nil {
		return
	}
	if msg.MessageType != chatv1.MessageType_MESSAGE_TYPE_WORKFLOW_EVENT {
		return
	}
	payload = strings.TrimSpace(payload)
	if payload == "" {
		return
	}
	card := &gigv1.WorkflowCard{}
	if err := protojson.Unmarshal([]byte(payload), card); err != nil {
		return
	}
	msg.WorkflowCardSnapshot = card
	if msg.WorkflowInstanceId == "" {
		msg.WorkflowInstanceId = strings.TrimSpace(card.GetWorkflowInstanceId())
	}
	if msg.WorkflowVersion == 0 {
		msg.WorkflowVersion = card.GetVersion()
	}
}

func (r *ChatRepository) GetConversations(
	ctx context.Context,
	userID string,
	pagination *commonv1.PaginationRequest,
	unreadOnly bool,
	scope chatv1.ConversationListScope,
) ([]*chatv1.Conversation, bool, error) {
	scope = normalizeConversationListScope(scope)
	query := fmt.Sprintf(`
        SELECT c.id, c.type, c.created_at, c.updated_at, c.gig_id,
               COALESCE(cp_data.participants, '[]'::json) AS participants,
               lm.content AS last_message_content,
               lm.message_type AS last_message_type,
               lm.created_at AS last_message_time,
               COALESCE(unread_data.unread_count, 0) AS unread_count,
               COALESCE(workflow_data.live_workflow_count, 0) AS live_workflow_count,
               COALESCE(workflow_data.ongoing_workflow_count, 0) AS ongoing_workflow_count,
               COALESCE(workflow_data.attention_workflow_count, 0) AS attention_workflow_count,
               workflow_data.top_workflow_state,
               workflow_data.top_requires_attention,
               workflow_data.top_updated_at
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
            ORDER BY m.conversation_seq DESC, m.id DESC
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
%s
        WHERE ($4::boolean = false OR COALESCE(unread_data.unread_count, 0) > 0)
          AND ($5::int <> %d OR COALESCE(workflow_data.live_workflow_count, 0) > 0)
        ORDER BY c.updated_at DESC
        LIMIT $2 OFFSET $3
    `, conversationWorkflowSummaryLateral("$1"), conversationListScopeGigs)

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
	rows, err := r.db.Query(
		ctx,
		query,
		userID,
		queryLimit,
		offset,
		unreadOnly,
		int32(scope),
	)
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
		var liveWorkflowCount int32
		var ongoingWorkflowCount int32
		var attentionWorkflowCount int32
		var typeStr string
		var gigIDNull sql.NullString
		var topWorkflowState sql.NullString
		var topWorkflowUpdatedAt sql.NullTime
		var createdAt, updatedAt time.Time
		var lastMsgTime sql.NullTime
		var topRequiresAttention bool

		err := rows.Scan(
			&conv.Id, &typeStr, &createdAt, &updatedAt, &gigIDNull,
			&participantsJSON, &lastMsgContent, &lastMsgType, &lastMsgTime, &unreadCount,
			&liveWorkflowCount, &ongoingWorkflowCount, &attentionWorkflowCount,
			&topWorkflowState, &topRequiresAttention, &topWorkflowUpdatedAt,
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
		if gigIDNull.Valid {
			conv.GigId = &gigIDNull.String
		}

		conv.UnreadCount = int32(unreadCount)
		conv.WorkflowSummary = hydrateConversationWorkflowSummary(
			liveWorkflowCount,
			ongoingWorkflowCount,
			attentionWorkflowCount,
			topWorkflowState,
			topRequiresAttention,
			topWorkflowUpdatedAt,
		)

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

func (r *ChatRepository) GetOrCreateConversation(ctx context.Context, userID, otherUserID string, gigID string) (*chatv1.Conversation, bool, error) {
	userID = strings.TrimSpace(userID)
	otherUserID = strings.TrimSpace(otherUserID)
	gigID = strings.TrimSpace(gigID)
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
				gig_id,
				direct_user_low,
				direct_user_high
			) VALUES ($1, 'DIRECT', $2, $3, $4)
			ON CONFLICT (type, direct_user_low, direct_user_high) DO NOTHING
			RETURNING id
		`, insertID, nullableString(gigID), directUserLow, directUserHigh).Scan(&convID)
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

	if gigID != "" {
		if _, err = tx.Exec(ctx, `
			UPDATE conversations
			SET gig_id = COALESCE(gig_id, $2)
			WHERE id = $1
		`, convID, gigID); err != nil {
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
	var gigIDNull sql.NullString
	var topWorkflowState sql.NullString
	var createdAt, updatedAt time.Time

	var lastMsgContent sql.NullString
	var lastMsgType sql.NullString
	var lastMsgTime sql.NullTime
	var unreadCount int32
	var liveWorkflowCount int32
	var ongoingWorkflowCount int32
	var attentionWorkflowCount int32
	var topWorkflowUpdatedAt sql.NullTime
	var topRequiresAttention bool

	err := r.db.QueryRow(ctx, fmt.Sprintf(`
        SELECT c.id, c.type, c.created_at, c.updated_at, c.gig_id,
               COALESCE(cp_data.participants, '[]'::json) AS participants,
               lm.content AS last_message_content,
               lm.message_type AS last_message_type,
               lm.created_at AS last_message_time,
               COALESCE(unread_data.unread_count, 0) AS unread_count,
               COALESCE(workflow_data.live_workflow_count, 0) AS live_workflow_count,
               COALESCE(workflow_data.ongoing_workflow_count, 0) AS ongoing_workflow_count,
               COALESCE(workflow_data.attention_workflow_count, 0) AS attention_workflow_count,
               workflow_data.top_workflow_state,
               workflow_data.top_requires_attention,
               workflow_data.top_updated_at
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
            ORDER BY m.conversation_seq DESC, m.id DESC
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
%s
        WHERE c.id = $1
    `, conversationWorkflowSummaryLateral("$2")), convID, currentUserID).Scan(
		&conv.Id, &typeStr, &createdAt, &updatedAt, &gigIDNull, &participantsJSON,
		&lastMsgContent, &lastMsgType, &lastMsgTime, &unreadCount,
		&liveWorkflowCount, &ongoingWorkflowCount, &attentionWorkflowCount,
		&topWorkflowState, &topRequiresAttention, &topWorkflowUpdatedAt,
	)

	if err != nil {
		return nil, err
	}

	// Convert timestamps to Unix milliseconds
	conv.CreatedAt = createdAt.UnixMilli()
	conv.UpdatedAt = updatedAt.UnixMilli()
	conv.UnreadCount = unreadCount
	conv.WorkflowSummary = hydrateConversationWorkflowSummary(
		liveWorkflowCount,
		ongoingWorkflowCount,
		attentionWorkflowCount,
		topWorkflowState,
		topRequiresAttention,
		topWorkflowUpdatedAt,
	)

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
	if gigIDNull.Valid {
		conv.GigId = &gigIDNull.String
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

	// Handle null media URLs and optional share identifiers.
	var mediaURL, mediaThumbnailURL, contentShareID, profileShareUserID interface{}
	if msg.MediaUrl != "" {
		mediaURL = msg.MediaUrl
	}
	if msg.MediaThumbnailUrl != "" {
		mediaThumbnailURL = msg.MediaThumbnailUrl
	}
	if msg.ContentShareId != "" {
		contentShareID = msg.ContentShareId
	}
	if msg.ProfileShareUserId != "" {
		profileShareUserID = msg.ProfileShareUserId
	}
	var workflowCardJSON, gigID interface{}
	if msg.GetWorkflowCardSnapshot() != nil {
		payload, err := marshalWorkflowCardSnapshot(msg.GetWorkflowCardSnapshot())
		if err != nil {
			return err
		}
		if strings.TrimSpace(payload) != "" {
			workflowCardJSON = payload
		}
	}
	if msg.GigId != "" {
		gigID = msg.GigId
	}
	var visibleTo interface{}
	if v := strings.TrimSpace(msg.GetVisibleToUserId()); v != "" {
		visibleTo = v
	}
	var workflowInstanceID, workflowEventID, workflowEventType interface{}
	if v := strings.TrimSpace(msg.GetWorkflowInstanceId()); v != "" {
		workflowInstanceID = v
	}
	if v := strings.TrimSpace(msg.GetWorkflowEventId()); v != "" {
		workflowEventID = v
	}
	if v := strings.TrimSpace(msg.GetWorkflowEventType()); v != "" {
		workflowEventType = v
	}
	mediaMetadata := msg.GetMediaMetadata()
	if mediaMetadata == nil {
		mediaMetadata = map[string]string{}
	}
	mediaMetadataJSON, err := json.Marshal(mediaMetadata)
	if err != nil {
		return err
	}

	err = r.db.QueryRow(ctx, `
        WITH next_seq AS (
            UPDATE conversations
            SET next_message_seq = next_message_seq + 1,
                updated_at = NOW()
            WHERE id = $2::uuid
            RETURNING next_message_seq
        )
        INSERT INTO messages (
            id, conversation_id, sender_id, content, message_type,
            media_url, media_thumbnail_url, content_share_id, profile_share_user_id,
            media_metadata, workflow_card_snapshot, gig_id, visible_to_user_id,
            workflow_instance_id, workflow_event_id, workflow_version,
            workflow_event_type, conversation_seq, created_at, updated_at
        )
        SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, next_seq.next_message_seq, $18, $19
        FROM next_seq
        RETURNING conversation_seq
    `, msg.Id, msg.ConversationId, msg.SenderId, msg.Content,
		msg.MessageType.String(), mediaURL, mediaThumbnailURL, contentShareID, profileShareUserID,
		mediaMetadataJSON, workflowCardJSON, gigID, visibleTo,
		workflowInstanceID, workflowEventID, msg.GetWorkflowVersion(),
		workflowEventType, createdAt, updatedAt).Scan(&msg.ConversationSeq)
	return err
}

func (r *ChatRepository) GetMessages(ctx context.Context, convID, viewerUserID string, pagination *commonv1.PaginationRequest) ([]*chatv1.Message, bool, error) {
	query := `
        SELECT m.id, m.conversation_id, m.sender_id, m.content, m.message_type,
               m.media_url, m.media_thumbnail_url, m.content_share_id, m.profile_share_user_id,
               m.media_metadata, m.workflow_card_snapshot, m.gig_id, m.visible_to_user_id,
               m.workflow_instance_id, m.workflow_event_id, m.workflow_version,
               m.workflow_event_type, m.conversation_seq,
               m.created_at, m.updated_at,
               COALESCE((SELECT array_agg(DISTINCT md.user_id) FROM message_deliveries md WHERE md.message_id = m.id), ARRAY[]::text[]) AS delivered_by,
               COALESCE((SELECT array_agg(DISTINCT mr.user_id) FROM message_reads mr WHERE mr.message_id = m.id), ARRAY[]::text[]) AS read_by
        FROM messages m
        WHERE m.conversation_id = $1 AND m.is_deleted = false
          AND (m.visible_to_user_id IS NULL OR m.visible_to_user_id = $4)
        ORDER BY m.conversation_seq DESC, m.id DESC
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
		var deliveredBy, readBy []string
		var messageTypeStr string
		var createdAt, updatedAt time.Time
		var mediaUrl, mediaThumbnailUrl, contentShareID, profileShareUserID sql.NullString
		var mediaMetadataRaw []byte
		var workflowCardRaw []byte
		var gigID sql.NullString
		var visibleTo sql.NullString
		var workflowInstanceID, workflowEventID, workflowEventType sql.NullString
		var conversationSeq int64
		var workflowVersion sql.NullInt64
		var content sql.NullString

		err := rows.Scan(&msg.Id, &msg.ConversationId, &msg.SenderId,
			&content, &messageTypeStr, &mediaUrl,
			&mediaThumbnailUrl, &contentShareID, &profileShareUserID, &mediaMetadataRaw,
			&workflowCardRaw, &gigID, &visibleTo,
			&workflowInstanceID, &workflowEventID, &workflowVersion,
			&workflowEventType, &conversationSeq,
			&createdAt, &updatedAt, &deliveredBy, &readBy)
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

		// Handle nullable media URLs and content_share_id
		if mediaUrl.Valid {
			msg.MediaUrl = mediaUrl.String
		}
		if mediaThumbnailUrl.Valid {
			msg.MediaThumbnailUrl = mediaThumbnailUrl.String
		}
		if contentShareID.Valid {
			msg.ContentShareId = contentShareID.String
		}
		if profileShareUserID.Valid {
			msg.ProfileShareUserId = profileShareUserID.String
		}
		msg.MediaMetadata = decodeMediaMetadata(mediaMetadataRaw)
		if gigID.Valid {
			msg.GigId = gigID.String
		}
		if visibleTo.Valid && strings.TrimSpace(visibleTo.String) != "" {
			v := strings.TrimSpace(visibleTo.String)
			msg.VisibleToUserId = &v
		}
		if workflowInstanceID.Valid {
			msg.WorkflowInstanceId = workflowInstanceID.String
		}
		if workflowEventID.Valid {
			msg.WorkflowEventId = workflowEventID.String
		}
		if workflowVersion.Valid {
			msg.WorkflowVersion = workflowVersion.Int64
		}
		if workflowEventType.Valid {
			msg.WorkflowEventType = workflowEventType.String
		}
		msg.ConversationSeq = conversationSeq

		msg.MessageType = messageTypeFromString(messageTypeStr)

		// Convert timestamps to Unix milliseconds
		msg.CreatedAt = createdAt.UnixMilli()
		msg.UpdatedAt = updatedAt.UnixMilli()

		msg.DeliveredBy = deliveredBy
		msg.ReadBy = readBy
		hydrateWorkflowCardSnapshot(&msg, string(workflowCardRaw))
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

// GetMessageByID returns a single message with read_by and sender summary (no visibility filter; internal use).
func (r *ChatRepository) GetMessageByID(ctx context.Context, conversationID, messageID string) (*chatv1.Message, error) {
	row := r.db.QueryRow(ctx, `
		SELECT m.id, m.conversation_id, m.sender_id, m.content, m.message_type,
		       m.media_url, m.media_thumbnail_url, m.content_share_id, m.profile_share_user_id,
		       m.media_metadata, m.workflow_card_snapshot, m.gig_id, m.visible_to_user_id,
		       m.workflow_instance_id, m.workflow_event_id, m.workflow_version,
		       m.workflow_event_type, m.conversation_seq,
		       m.created_at, m.updated_at,
		       COALESCE((SELECT array_agg(DISTINCT md.user_id) FROM message_deliveries md WHERE md.message_id = m.id), ARRAY[]::text[]) AS delivered_by,
		       COALESCE((SELECT array_agg(DISTINCT mr.user_id) FROM message_reads mr WHERE mr.message_id = m.id), ARRAY[]::text[]) AS read_by
		FROM messages m
		WHERE m.id = $1::uuid AND m.conversation_id = $2::uuid AND m.is_deleted = false
	`, messageID, conversationID)

	var msg chatv1.Message
	var deliveredBy, readBy []string
	var messageTypeStr string
	var createdAt, updatedAt time.Time
	var mediaURL, mediaThumbnailURL, contentShareID, profileShareUserID sql.NullString
	var mediaMetadataRaw []byte
	var workflowCardRaw []byte
	var gigID sql.NullString
	var visibleTo sql.NullString
	var workflowInstanceID, workflowEventID, workflowEventType sql.NullString
	var conversationSeq int64
	var workflowVersion sql.NullInt64
	var content sql.NullString

	if err := row.Scan(&msg.Id, &msg.ConversationId, &msg.SenderId,
		&content, &messageTypeStr, &mediaURL,
		&mediaThumbnailURL, &contentShareID, &profileShareUserID, &mediaMetadataRaw,
		&workflowCardRaw, &gigID, &visibleTo,
		&workflowInstanceID, &workflowEventID, &workflowVersion,
		&workflowEventType, &conversationSeq,
		&createdAt, &updatedAt, &deliveredBy, &readBy); err != nil {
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
	if contentShareID.Valid {
		msg.ContentShareId = contentShareID.String
	}
	if profileShareUserID.Valid {
		msg.ProfileShareUserId = profileShareUserID.String
	}
	msg.MediaMetadata = decodeMediaMetadata(mediaMetadataRaw)
	if gigID.Valid {
		msg.GigId = gigID.String
	}
	if visibleTo.Valid && strings.TrimSpace(visibleTo.String) != "" {
		v := strings.TrimSpace(visibleTo.String)
		msg.VisibleToUserId = &v
	}
	if workflowInstanceID.Valid {
		msg.WorkflowInstanceId = workflowInstanceID.String
	}
	if workflowEventID.Valid {
		msg.WorkflowEventId = workflowEventID.String
	}
	if workflowVersion.Valid {
		msg.WorkflowVersion = workflowVersion.Int64
	}
	if workflowEventType.Valid {
		msg.WorkflowEventType = workflowEventType.String
	}
	msg.ConversationSeq = conversationSeq

	msg.MessageType = messageTypeFromString(messageTypeStr)

	msg.CreatedAt = createdAt.UnixMilli()
	msg.UpdatedAt = updatedAt.UnixMilli()
	msg.DeliveredBy = deliveredBy
	msg.ReadBy = readBy
	hydrateWorkflowCardSnapshot(&msg, string(workflowCardRaw))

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

func (r *ChatRepository) ListConversationSharedContents(
	ctx context.Context,
	convID string,
	pagination *commonv1.PaginationRequest,
	pivotContentID string,
) ([]SharedContentItem, bool, error) {
	if pagination == nil {
		pagination = &commonv1.PaginationRequest{Page: 1, PageSize: 20}
	}
	limit := pagination.GetPageSize()
	if limit <= 0 {
		limit = 20
	}
	const maxSharedContentPageSize = 100
	if limit > maxSharedContentPageSize {
		limit = maxSharedContentPageSize
	}
	offset := (pagination.GetPage() - 1) * limit
	if offset < 0 {
		offset = 0
	}
	queryLimit := limit + 1

	// Deduplicate by content_share_id per conversation using latest message timestamp.
	// Optional pivotContentID is prioritized on first page without changing overall ordering guarantees.
	query := `
		WITH dedup AS (
			SELECT
				m.content_share_id,
				MAX(m.created_at) AS shared_at,
				(array_agg(m.sender_id ORDER BY m.created_at DESC))[1] AS shared_by_user_id
			FROM messages m
			WHERE m.conversation_id = $1::uuid
			  AND m.is_deleted = false
			  AND m.message_type = 'MESSAGE_TYPE_CONTENT_SHARE'
			  AND m.content_share_id IS NOT NULL
			  AND m.content_share_id <> ''
			GROUP BY m.content_share_id
		)
		SELECT
			d.content_share_id,
			d.shared_by_user_id,
			d.shared_at
		FROM dedup d
		ORDER BY
			CASE WHEN $4 <> '' AND d.content_share_id = $4 THEN 0 ELSE 1 END ASC,
			d.shared_at DESC
		LIMIT $2 OFFSET $3
	`

	rows, err := r.db.Query(ctx, query, convID, queryLimit, offset, pivotContentID)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	items := make([]SharedContentItem, 0, limit)
	for rows.Next() {
		var contentID, sharedByUserID string
		var sharedAt time.Time
		if err := rows.Scan(&contentID, &sharedByUserID, &sharedAt); err != nil {
			return nil, false, err
		}
		items = append(items, SharedContentItem{
			ContentID:      contentID,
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
		if _, err := r.db.Exec(ctx, `
			INSERT INTO message_deliveries (message_id, user_id)
			SELECT m.id, $2
			FROM messages m
			LEFT JOIN message_deliveries md ON md.message_id = m.id AND md.user_id = $2
			WHERE m.conversation_id = $1::uuid
			  AND m.is_deleted = false
			  AND m.sender_id != $2
			  AND (m.visible_to_user_id IS NULL OR m.visible_to_user_id = $2)
			  AND md.message_id IS NULL
		`, convID, userID); err != nil {
			return 0, err
		}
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
		if _, err := r.db.Exec(ctx, `
			WITH target AS (
				SELECT created_at
				FROM messages
				WHERE id = $2::uuid AND conversation_id = $1::uuid
				LIMIT 1
			)
			INSERT INTO message_deliveries (message_id, user_id)
			SELECT m.id, $3
			FROM messages m
			JOIN target t ON true
			LEFT JOIN message_deliveries md ON md.message_id = m.id AND md.user_id = $3
			WHERE m.conversation_id = $1::uuid
			  AND m.is_deleted = false
			  AND m.sender_id != $3
			  AND (m.visible_to_user_id IS NULL OR m.visible_to_user_id = $3)
			  AND m.created_at <= t.created_at
			  AND md.message_id IS NULL
		`, convID, msgID, userID); err != nil {
			return 0, err
		}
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

func (r *ChatRepository) Ping(ctx context.Context) error {
	return r.db.Ping(ctx)
}

func (r *ChatRepository) PurgeAccountDeletionData(ctx context.Context, userID string) error {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil
	}
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `SELECT conversation_id FROM conversation_participants WHERE user_id = $1`, userID)
	if err != nil {
		return err
	}
	affectedConversations := make([]string, 0)
	for rows.Next() {
		var conversationID string
		if err := rows.Scan(&conversationID); err != nil {
			rows.Close()
			return err
		}
		affectedConversations = append(affectedConversations, conversationID)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	statements := []string{
		`DELETE FROM message_reads WHERE user_id = $1`,
		`DELETE FROM message_deliveries WHERE user_id = $1`,
		`DELETE FROM conversation_workflow_views WHERE viewer_id = $1`,
		`DELETE FROM conversation_participants WHERE user_id = $1`,
	}
	for _, stmt := range statements {
		if _, err := tx.Exec(ctx, stmt, userID); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `
		UPDATE messages
		SET content = NULL,
		    media_url = NULL,
		    media_thumbnail_url = NULL,
		    media_metadata = '{}'::jsonb,
		    content_share_id = NULL,
		    profile_share_user_id = NULL,
		    location_data = NULL,
		    file_data = NULL,
		    workflow_card_snapshot = NULL,
		    visible_to_user_id = NULL,
		    is_deleted = TRUE,
		    updated_at = NOW()
		WHERE sender_id = $1
	`, userID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE messages
		SET profile_share_user_id = NULL,
		    visible_to_user_id = CASE WHEN visible_to_user_id = $1 THEN NULL ELSE visible_to_user_id END,
		    updated_at = NOW()
		WHERE profile_share_user_id = $1 OR visible_to_user_id = $1
	`, userID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM conversations c
		WHERE c.type = 'direct'
		  AND c.id::text = ANY($1)
		  AND (
		    SELECT COUNT(*)
		    FROM conversation_participants cp
		    WHERE cp.conversation_id = c.id
		  ) < 2
	`, affectedConversations); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

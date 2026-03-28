package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

var ErrWorkflowProjectionConflict = errors.New("workflow projection conflict")

type storedWorkflowProjection struct {
	projection *chatv1.ConversationWorkflowProjection
	ribbonJSON string
	cardJSON   string
}

type mutationDecision int

const (
	mutationApply mutationDecision = iota
	mutationNoop
	mutationConflict
)

func marshalWorkflowRibbonItem(item *gigv1.WorkflowRibbonItem) (string, error) {
	if item == nil {
		return "", nil
	}
	raw, err := protojson.MarshalOptions{
		UseProtoNames:   true,
		EmitUnpopulated: true,
	}.Marshal(item)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func hydrateWorkflowRibbonItem(payload string) *gigv1.WorkflowRibbonItem {
	payload = strings.TrimSpace(payload)
	if payload == "" {
		return nil
	}
	item := &gigv1.WorkflowRibbonItem{}
	if err := protojson.Unmarshal([]byte(payload), item); err != nil {
		return nil
	}
	return item
}

func hydrateWorkflowCard(payload string) *gigv1.WorkflowCard {
	payload = strings.TrimSpace(payload)
	if payload == "" {
		return nil
	}
	card := &gigv1.WorkflowCard{}
	if err := protojson.Unmarshal([]byte(payload), card); err != nil {
		return nil
	}
	return card
}

func resolveMonotonicMutation(existingVersion int64, existingEventID, existingPrimaryJSON, existingSecondaryJSON string, incomingVersion int64, incomingEventID, incomingPrimaryJSON, incomingSecondaryJSON string) mutationDecision {
	switch {
	case existingVersion > incomingVersion:
		return mutationNoop
	case existingVersion < incomingVersion:
		return mutationApply
	case existingEventID == incomingEventID &&
		existingPrimaryJSON == incomingPrimaryJSON &&
		existingSecondaryJSON == incomingSecondaryJSON:
		return mutationNoop
	default:
		return mutationConflict
	}
}

func cloneWorkflowRibbonItem(item *gigv1.WorkflowRibbonItem) *gigv1.WorkflowRibbonItem {
	if item == nil {
		return nil
	}
	return proto.Clone(item).(*gigv1.WorkflowRibbonItem)
}

func cloneWorkflowCard(card *gigv1.WorkflowCard) *gigv1.WorkflowCard {
	if card == nil {
		return nil
	}
	return proto.Clone(card).(*gigv1.WorkflowCard)
}

func (r *ChatRepository) getStoredWorkflowProjection(
	ctx context.Context,
	conversationID, workflowInstanceID, viewerID string,
) (*storedWorkflowProjection, error) {
	row := r.db.QueryRow(ctx, `
		SELECT conversation_id, workflow_instance_id, gig_id, quote_id, viewer_id,
		       workflow_version, source_event_id, ribbon_item, active_card, updated_at
		FROM conversation_workflow_projections
		WHERE conversation_id = $1::uuid
		  AND workflow_instance_id = $2::uuid
		  AND viewer_id = $3
		LIMIT 1
	`, conversationID, workflowInstanceID, viewerID)

	var projection chatv1.ConversationWorkflowProjection
	var quoteID sql.NullString
	var ribbonJSON, cardJSON string
	var updatedAt time.Time
	if err := row.Scan(
		&projection.ConversationId,
		&projection.WorkflowInstanceId,
		&projection.GigId,
		&quoteID,
		&projection.ViewerId,
		&projection.WorkflowVersion,
		&projection.SourceEventId,
		&ribbonJSON,
		&cardJSON,
		&updatedAt,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	if quoteID.Valid {
		projection.QuoteId = quoteID.String
	}
	projection.RibbonItem = hydrateWorkflowRibbonItem(ribbonJSON)
	projection.ActiveCard = hydrateWorkflowCard(cardJSON)
	projection.UpdatedAt = updatedAt.UnixMilli()
	return &storedWorkflowProjection{
		projection: &projection,
		ribbonJSON: ribbonJSON,
		cardJSON:   cardJSON,
	}, nil
}

func (r *ChatRepository) GetConversationWorkflowProjections(
	ctx context.Context,
	conversationID, viewerID string,
) ([]*chatv1.ConversationWorkflowProjection, error) {
	rows, err := r.db.Query(ctx, `
		SELECT conversation_id, workflow_instance_id, gig_id, quote_id, viewer_id,
		       workflow_version, source_event_id, ribbon_item, active_card, updated_at
		FROM conversation_workflow_projections
		WHERE conversation_id = $1::uuid
		  AND viewer_id = $2
		ORDER BY updated_at DESC, workflow_instance_id ASC
	`, conversationID, viewerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*chatv1.ConversationWorkflowProjection
	for rows.Next() {
		var projection chatv1.ConversationWorkflowProjection
		var quoteID sql.NullString
		var ribbonJSON, cardJSON string
		var updatedAt time.Time
		if err := rows.Scan(
			&projection.ConversationId,
			&projection.WorkflowInstanceId,
			&projection.GigId,
			&quoteID,
			&projection.ViewerId,
			&projection.WorkflowVersion,
			&projection.SourceEventId,
			&ribbonJSON,
			&cardJSON,
			&updatedAt,
		); err != nil {
			return nil, err
		}
		if quoteID.Valid {
			projection.QuoteId = quoteID.String
		}
		projection.RibbonItem = hydrateWorkflowRibbonItem(ribbonJSON)
		projection.ActiveCard = hydrateWorkflowCard(cardJSON)
		projection.UpdatedAt = updatedAt.UnixMilli()
		out = append(out, &projection)
	}
	return out, rows.Err()
}

func (r *ChatRepository) UpsertConversationWorkflowProjection(
	ctx context.Context,
	projection *chatv1.ConversationWorkflowProjection,
) (*chatv1.ConversationWorkflowProjection, bool, error) {
	if projection == nil {
		return nil, false, errors.New("projection is required")
	}
	conversationID := strings.TrimSpace(projection.GetConversationId())
	workflowInstanceID := strings.TrimSpace(projection.GetWorkflowInstanceId())
	viewerID := strings.TrimSpace(projection.GetViewerId())
	sourceEventID := strings.TrimSpace(projection.GetSourceEventId())
	if conversationID == "" || workflowInstanceID == "" || viewerID == "" {
		return nil, false, errors.New("conversation_id, workflow_instance_id, and viewer_id are required")
	}
	if sourceEventID == "" {
		return nil, false, errors.New("source_event_id is required")
	}
	if projection.GetWorkflowVersion() <= 0 {
		return nil, false, errors.New("workflow_version must be positive")
	}

	ribbonJSON, err := marshalWorkflowRibbonItem(projection.GetRibbonItem())
	if err != nil {
		return nil, false, fmt.Errorf("marshal ribbon_item: %w", err)
	}
	cardJSON, err := marshalSmartCard(projection.GetActiveCard())
	if err != nil {
		return nil, false, fmt.Errorf("marshal active_card: %w", err)
	}
	if strings.TrimSpace(ribbonJSON) == "" || strings.TrimSpace(cardJSON) == "" {
		return nil, false, errors.New("ribbon_item and active_card are required")
	}

	existing, err := r.getStoredWorkflowProjection(ctx, conversationID, workflowInstanceID, viewerID)
	if err != nil {
		return nil, false, err
	}
	if existing != nil {
		switch resolveMonotonicMutation(
			existing.projection.GetWorkflowVersion(),
			existing.projection.GetSourceEventId(),
			existing.ribbonJSON,
			existing.cardJSON,
			projection.GetWorkflowVersion(),
			sourceEventID,
			ribbonJSON,
			cardJSON,
		) {
		case mutationNoop:
			return existing.projection, false, nil
		case mutationConflict:
			return nil, false, fmt.Errorf("%w: projection workflow=%s viewer=%s version=%d existing_event=%s incoming_event=%s",
				ErrWorkflowProjectionConflict,
				workflowInstanceID,
				viewerID,
				projection.GetWorkflowVersion(),
				existing.projection.GetSourceEventId(),
				sourceEventID,
			)
		}
	}

	now := time.Now().UTC()
	row := r.db.QueryRow(ctx, `
		INSERT INTO conversation_workflow_projections (
			conversation_id, workflow_instance_id, gig_id, quote_id, viewer_id,
			workflow_version, source_event_id, ribbon_item, active_card, created_at, updated_at
		) VALUES ($1::uuid, $2::uuid, $3, NULLIF($4, ''), $5, $6, $7, $8::jsonb, $9::jsonb, $10, $10)
		ON CONFLICT (conversation_id, workflow_instance_id, viewer_id)
		DO UPDATE SET
			gig_id = EXCLUDED.gig_id,
			quote_id = EXCLUDED.quote_id,
			workflow_version = EXCLUDED.workflow_version,
			source_event_id = EXCLUDED.source_event_id,
			ribbon_item = EXCLUDED.ribbon_item,
			active_card = EXCLUDED.active_card,
			updated_at = EXCLUDED.updated_at
		WHERE conversation_workflow_projections.workflow_version < EXCLUDED.workflow_version
		RETURNING conversation_id, workflow_instance_id, gig_id, quote_id, viewer_id,
		          workflow_version, source_event_id, updated_at
	`, conversationID, workflowInstanceID, strings.TrimSpace(projection.GetGigId()), strings.TrimSpace(projection.GetQuoteId()), viewerID,
		projection.GetWorkflowVersion(), sourceEventID, ribbonJSON, cardJSON, now)

	stored := &chatv1.ConversationWorkflowProjection{}
	var storedQuoteID sql.NullString
	var updatedAt time.Time
	if err := row.Scan(
		&stored.ConversationId,
		&stored.WorkflowInstanceId,
		&stored.GigId,
		&storedQuoteID,
		&stored.ViewerId,
		&stored.WorkflowVersion,
		&stored.SourceEventId,
		&updatedAt,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			existing, loadErr := r.getStoredWorkflowProjection(ctx, conversationID, workflowInstanceID, viewerID)
			if loadErr != nil {
				return nil, false, loadErr
			}
			if existing == nil {
				return nil, false, pgx.ErrNoRows
			}
			switch resolveMonotonicMutation(
				existing.projection.GetWorkflowVersion(),
				existing.projection.GetSourceEventId(),
				existing.ribbonJSON,
				existing.cardJSON,
				projection.GetWorkflowVersion(),
				sourceEventID,
				ribbonJSON,
				cardJSON,
			) {
			case mutationNoop:
				return existing.projection, false, nil
			case mutationConflict:
				return nil, false, fmt.Errorf("%w: projection workflow=%s viewer=%s version=%d existing_event=%s incoming_event=%s",
					ErrWorkflowProjectionConflict,
					workflowInstanceID,
					viewerID,
					projection.GetWorkflowVersion(),
					existing.projection.GetSourceEventId(),
					sourceEventID,
				)
			default:
				return nil, false, pgx.ErrNoRows
			}
		}
		return nil, false, err
	}
	if storedQuoteID.Valid {
		stored.QuoteId = storedQuoteID.String
	}
	stored.RibbonItem = cloneWorkflowRibbonItem(projection.GetRibbonItem())
	stored.ActiveCard = cloneWorkflowCard(projection.GetActiveCard())
	stored.UpdatedAt = updatedAt.UnixMilli()
	return stored, true, nil
}

type storedSmartMessageRecord struct {
	Message       *chatv1.Message
	SourceEventID string
	SmartCardJSON string
}

func (r *ChatRepository) loadStoredSmartMessageRecord(
	ctx context.Context,
	conversationID, projectionKey, visibleToUserID string,
) (*storedSmartMessageRecord, error) {
	query := `
		SELECT m.id, m.conversation_id, m.sender_id, m.content, m.message_type,
		       m.media_url, m.media_thumbnail_url, m.content_share_id,
		       m.media_metadata, m.smart_card, m.gig_id, m.visible_to_user_id,
		       m.workflow_instance_id, m.smart_projection_key, m.smart_version, m.smart_source_event_id,
		       m.created_at, m.updated_at,
		       COALESCE((SELECT array_agg(DISTINCT md.user_id) FROM message_deliveries md WHERE md.message_id = m.id), ARRAY[]::text[]) AS delivered_by,
		       COALESCE((SELECT array_agg(DISTINCT mr.user_id) FROM message_reads mr WHERE mr.message_id = m.id), ARRAY[]::text[]) AS read_by
		FROM messages m
		WHERE m.conversation_id = $1::uuid
		  AND m.smart_projection_key = $2
	`
	args := []any{conversationID, projectionKey}
	if strings.TrimSpace(visibleToUserID) == "" {
		query += ` AND m.visible_to_user_id IS NULL`
	} else {
		query += ` AND m.visible_to_user_id = $3::uuid`
		args = append(args, visibleToUserID)
	}
	query += `
		ORDER BY m.updated_at DESC
		LIMIT 1
	`

	row := r.db.QueryRow(ctx, query, args...)
	var msg chatv1.Message
	var messageTypeStr string
	var createdAt, updatedAt time.Time
	var mediaURL, mediaThumbnailURL, contentShareID sql.NullString
	var mediaMetadataRaw []byte
	var smartCardRaw []byte
	var gigID sql.NullString
	var visibleTo, workflowInstanceID, smartProjectionKey sql.NullString
	var smartVersion sql.NullInt64
	var smartSourceEventID sql.NullString
	var content sql.NullString
	var deliveredBy, readBy []string

	if err := row.Scan(
		&msg.Id, &msg.ConversationId, &msg.SenderId, &content, &messageTypeStr,
		&mediaURL, &mediaThumbnailURL, &contentShareID, &mediaMetadataRaw, &smartCardRaw,
		&gigID, &visibleTo, &workflowInstanceID, &smartProjectionKey, &smartVersion,
		&smartSourceEventID, &createdAt, &updatedAt, &deliveredBy, &readBy,
	); err != nil {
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
	if smartProjectionKey.Valid {
		msg.SmartProjectionKey = smartProjectionKey.String
	}
	if smartVersion.Valid {
		msg.SmartVersion = smartVersion.Int64
	}
	msg.MessageType = messageTypeFromString(messageTypeStr)
	msg.CreatedAt = createdAt.UnixMilli()
	msg.UpdatedAt = updatedAt.UnixMilli()
	msg.DeliveredBy = deliveredBy
	msg.ReadBy = readBy
	hydrateSmartCard(&msg, string(smartCardRaw))
	if userInfo, err := r.userClient.GetUser(ctx, msg.SenderId); err == nil && userInfo != nil {
		msg.Sender = &chatv1.UserSummary{Id: msg.SenderId, Username: userInfo.Username}
	} else {
		msg.Sender = &chatv1.UserSummary{Id: msg.SenderId, Username: msg.SenderId}
	}
	return &storedSmartMessageRecord{
		Message:       &msg,
		SourceEventID: strings.TrimSpace(smartSourceEventID.String),
		SmartCardJSON: strings.TrimSpace(string(smartCardRaw)),
	}, nil
}

func (r *ChatRepository) UpsertSmartCardMessage(ctx context.Context, msg *chatv1.Message, sourceEventID string) (*chatv1.Message, bool, error) {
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
		if cardGigID := strings.TrimSpace(card.GetGigId()); cardGigID != "" && strings.TrimSpace(msg.GetGigId()) != "" && cardGigID != strings.TrimSpace(msg.GetGigId()) {
			return nil, false, errors.New("gig_id must match smart_card.gig_id")
		}
	}

	payload, err := marshalSmartCard(msg.GetSmartCard())
	if err != nil {
		return nil, false, err
	}
	sourceEventID = strings.TrimSpace(sourceEventID)
	if sourceEventID == "" {
		return nil, false, errors.New("source_event_id is required")
	}

	msg.MessageType = chatv1.MessageType_MESSAGE_TYPE_SMART
	createdAt := time.UnixMilli(msg.GetCreatedAt())
	updatedAt := time.UnixMilli(msg.GetUpdatedAt())
	if msg.GetCreatedAt() == 0 {
		createdAt = time.Now().UTC()
	}
	if msg.GetUpdatedAt() == 0 {
		updatedAt = createdAt
	}

	var visibleTo any
	if v := strings.TrimSpace(msg.GetVisibleToUserId()); v != "" {
		visibleTo = v
	}
	var gigID any
	if v := strings.TrimSpace(msg.GetGigId()); v != "" {
		gigID = v
	}

	existing, err := r.loadStoredSmartMessageRecord(ctx, msg.GetConversationId(), msg.GetSmartProjectionKey(), msg.GetVisibleToUserId())
	if err != nil {
		return nil, false, err
	}
	if existing != nil {
		switch resolveMonotonicMutation(
			existing.Message.GetSmartVersion(),
			existing.SourceEventID,
			existing.SmartCardJSON,
			existing.Message.GetSenderId(),
			msg.GetSmartVersion(),
			sourceEventID,
			strings.TrimSpace(payload),
			msg.GetSenderId(),
		) {
		case mutationNoop:
			return existing.Message, false, nil
		case mutationConflict:
			return nil, false, fmt.Errorf("%w: smart_message workflow=%s projection=%s version=%d existing_event=%s incoming_event=%s",
				ErrWorkflowProjectionConflict,
				msg.GetWorkflowInstanceId(),
				msg.GetSmartProjectionKey(),
				msg.GetSmartVersion(),
				existing.SourceEventID,
				sourceEventID,
			)
		}
	}

	mediaMetadataJSON := []byte("{}")

	var appliedMessageID string
	if visibleTo != nil {
		err = r.db.QueryRow(ctx, `
			INSERT INTO messages (
				id, conversation_id, sender_id, content, message_type, media_metadata,
				smart_card, gig_id, visible_to_user_id,
				workflow_instance_id, smart_projection_key, smart_version, smart_source_event_id,
				created_at, updated_at
			) VALUES ($1, $2, $3, '', $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
			ON CONFLICT (conversation_id, smart_projection_key, visible_to_user_id)
			WHERE smart_projection_key IS NOT NULL AND visible_to_user_id IS NOT NULL
			DO UPDATE SET
				smart_card = EXCLUDED.smart_card,
				smart_version = EXCLUDED.smart_version,
				smart_source_event_id = EXCLUDED.smart_source_event_id,
				workflow_instance_id = EXCLUDED.workflow_instance_id,
				gig_id = EXCLUDED.gig_id,
				sender_id = EXCLUDED.sender_id,
				updated_at = EXCLUDED.updated_at
			WHERE COALESCE(messages.smart_version, 0) < EXCLUDED.smart_version
			RETURNING id
		`, msg.Id, msg.ConversationId, msg.SenderId, msg.MessageType.String(), mediaMetadataJSON,
			payload, gigID, visibleTo,
			msg.GetWorkflowInstanceId(), msg.GetSmartProjectionKey(), msg.GetSmartVersion(), sourceEventID, createdAt, updatedAt).Scan(&appliedMessageID)
	} else {
		err = r.db.QueryRow(ctx, `
			INSERT INTO messages (
				id, conversation_id, sender_id, content, message_type, media_metadata,
				smart_card, gig_id,
				workflow_instance_id, smart_projection_key, smart_version, smart_source_event_id,
				created_at, updated_at
			) VALUES ($1, $2, $3, '', $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
			ON CONFLICT (conversation_id, smart_projection_key)
			WHERE smart_projection_key IS NOT NULL AND visible_to_user_id IS NULL
			DO UPDATE SET
				smart_card = EXCLUDED.smart_card,
				smart_version = EXCLUDED.smart_version,
				smart_source_event_id = EXCLUDED.smart_source_event_id,
				workflow_instance_id = EXCLUDED.workflow_instance_id,
				gig_id = EXCLUDED.gig_id,
				sender_id = EXCLUDED.sender_id,
				updated_at = EXCLUDED.updated_at
			WHERE COALESCE(messages.smart_version, 0) < EXCLUDED.smart_version
			RETURNING id
		`, msg.Id, msg.ConversationId, msg.SenderId, msg.MessageType.String(), mediaMetadataJSON,
			payload, gigID,
			msg.GetWorkflowInstanceId(), msg.GetSmartProjectionKey(), msg.GetSmartVersion(), sourceEventID, createdAt, updatedAt).Scan(&appliedMessageID)
	}
	applied := true
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			return nil, false, err
		}
		applied = false
	}

	stored, loadErr := r.loadStoredSmartMessageRecord(ctx, msg.GetConversationId(), msg.GetSmartProjectionKey(), msg.GetVisibleToUserId())
	if loadErr != nil {
		return nil, false, loadErr
	}
	if stored == nil {
		return nil, false, pgx.ErrNoRows
	}
	if !applied {
		switch resolveMonotonicMutation(
			stored.Message.GetSmartVersion(),
			stored.SourceEventID,
			stored.SmartCardJSON,
			stored.Message.GetSenderId(),
			msg.GetSmartVersion(),
			sourceEventID,
			strings.TrimSpace(payload),
			msg.GetSenderId(),
		) {
		case mutationNoop:
			return stored.Message, false, nil
		case mutationConflict:
			return nil, false, fmt.Errorf("%w: smart_message workflow=%s projection=%s version=%d existing_event=%s incoming_event=%s",
				ErrWorkflowProjectionConflict,
				msg.GetWorkflowInstanceId(),
				msg.GetSmartProjectionKey(),
				msg.GetSmartVersion(),
				stored.SourceEventID,
				sourceEventID,
			)
		default:
			return stored.Message, false, nil
		}
	}
	_ = appliedMessageID
	return stored.Message, true, nil
}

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

func ribbonItemFromWorkflowCard(card *gigv1.WorkflowCard) *gigv1.WorkflowRibbonItem {
	if card == nil {
		return nil
	}
	ribbon := &gigv1.WorkflowRibbonItem{
		WorkflowInstanceId:   card.GetWorkflowInstanceId(),
		GigId:                card.GetGigId(),
		QuoteId:              card.GetQuoteId(),
		ConversationId:       card.GetConversationId(),
		ViewerRole:           card.GetViewerRole(),
		WorkflowState:        card.GetWorkflowState(),
		Version:              card.GetVersion(),
		Title:                strings.TrimSpace(card.GetTitle()),
		Description:          strings.TrimSpace(card.GetBody()),
		TruncatedDescription: strings.TrimSpace(card.GetBody()),
		StateLabel:           strings.TrimSpace(card.GetStateLabel()),
		MediaUrl:             strings.TrimSpace(card.GetMediaUrl()),
		ContentId:            strings.TrimSpace(card.GetContentId()),
		RequiresAttention:    card.GetRequiresAttention(),
		SortUpdatedAt:        card.GetUpdatedAt(),
		IsTerminal:           card.GetIsTerminal(),
		Price:                card.GetPrice(),
		Currency:             strings.TrimSpace(card.GetCurrency()),
	}
	if len(card.GetActions()) > 0 {
		ribbon.PrimaryAction = proto.Clone(card.GetActions()[0]).(*gigv1.WorkflowAction)
	}
	if len(card.GetActions()) > 1 {
		ribbon.SecondaryActions = make([]*gigv1.WorkflowAction, 0, len(card.GetActions())-1)
		for _, action := range card.GetActions()[1:] {
			ribbon.SecondaryActions = append(ribbon.SecondaryActions, proto.Clone(action).(*gigv1.WorkflowAction))
		}
	}
	return ribbon
}

func parseViewerIDFromProjectionKey(projectionKey string) string {
	parts := strings.Split(strings.TrimSpace(projectionKey), ":")
	for i := 0; i+1 < len(parts); i++ {
		if parts[i] == "viewer" {
			return strings.TrimSpace(parts[i+1])
		}
	}
	return ""
}

func (r *ChatRepository) BackfillMessageDeliveriesFromReads(ctx context.Context) (int64, error) {
	result, err := r.db.Exec(ctx, `
		INSERT INTO message_deliveries (message_id, user_id, delivered_at)
		SELECT mr.message_id, mr.user_id, mr.read_at
		FROM message_reads mr
		ON CONFLICT (message_id, user_id) DO NOTHING
	`)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

func (r *ChatRepository) BackfillWorkflowProjectionsFromSmartMessages(ctx context.Context) (int, error) {
	rows, err := r.db.Query(ctx, `
		SELECT conversation_id, workflow_instance_id, gig_id, visible_to_user_id,
		       smart_projection_key, smart_version, smart_source_event_id, smart_card
		FROM messages
		WHERE is_deleted = false
		  AND message_type = 'MESSAGE_TYPE_SMART'
		  AND smart_projection_key LIKE 'workflow:%:viewer:%:active'
		  AND smart_card IS NOT NULL
		ORDER BY updated_at ASC
	`)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	applied := 0
	for rows.Next() {
		var conversationID, workflowInstanceID string
		var gigID sql.NullString
		var visibleTo sql.NullString
		var projectionKey string
		var version int64
		var sourceEventID sql.NullString
		var smartCardRaw []byte
		if err := rows.Scan(&conversationID, &workflowInstanceID, &gigID, &visibleTo, &projectionKey, &version, &sourceEventID, &smartCardRaw); err != nil {
			return applied, err
		}
		card := hydrateWorkflowCard(string(smartCardRaw))
		ribbon := ribbonItemFromWorkflowCard(card)
		if card == nil || ribbon == nil {
			continue
		}
		viewerID := strings.TrimSpace(visibleTo.String)
		if viewerID == "" {
			viewerID = parseViewerIDFromProjectionKey(projectionKey)
		}
		if viewerID == "" {
			continue
		}
		projection := &chatv1.ConversationWorkflowProjection{
			ConversationId:     conversationID,
			WorkflowInstanceId: workflowInstanceID,
			GigId:              strings.TrimSpace(gigID.String),
			QuoteId:            strings.TrimSpace(card.GetQuoteId()),
			ViewerId:           viewerID,
			WorkflowVersion:    version,
			SourceEventId:      strings.TrimSpace(sourceEventID.String),
			RibbonItem:         ribbon,
			ActiveCard:         card,
		}
		if projection.GetSourceEventId() == "" {
			projection.SourceEventId = fmt.Sprintf("backfill:%s:%s:%d", conversationID, projectionKey, version)
		}
		if _, projectionApplied, err := r.UpsertConversationWorkflowProjection(ctx, projection); err != nil {
			if errors.Is(err, ErrWorkflowProjectionConflict) {
				log.Warn().Err(err).Str("conversation_id", conversationID).Str("projection_key", projectionKey).Msg("workflow projection backfill conflict")
				continue
			}
			return applied, err
		} else if projectionApplied {
			applied++
		}
	}
	return applied, rows.Err()
}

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
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

var ErrWorkflowViewConflict = errors.New("workflow view conflict")

type workflowQueryer interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

type storedWorkflowView struct {
	view           *chatv1.ConversationWorkflowView
	ribbonJSON     string
	detailCardJSON string
}

type storedWorkflowMessageRecord struct {
	Message          *chatv1.Message
	WorkflowCardJSON string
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
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal([]byte(payload), item); err != nil {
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
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal([]byte(payload), card); err != nil {
		return nil
	}
	return card
}

func resolveMonotonicMutation(
	existingVersion int64,
	existingEventID, existingPrimaryJSON, existingSecondaryJSON string,
	incomingVersion int64,
	incomingEventID, incomingPrimaryJSON, incomingSecondaryJSON string,
) mutationDecision {
	switch {
	case existingVersion > incomingVersion:
		return mutationNoop
	case existingVersion < incomingVersion:
		return mutationApply
	// A replay/repair of the same canonical workflow event should be able to
	// normalize payload drift without being treated as a conflicting mutation.
	case existingEventID == incomingEventID:
		if existingPrimaryJSON == incomingPrimaryJSON &&
			existingSecondaryJSON == incomingSecondaryJSON {
			return mutationNoop
		}
		return mutationApply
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

func (r *ChatRepository) getStoredWorkflowView(
	ctx context.Context,
	conversationID, workflowInstanceID, viewerID string,
) (*storedWorkflowView, error) {
	return r.getStoredWorkflowViewWithQuerier(
		ctx,
		r.db,
		conversationID,
		workflowInstanceID,
		viewerID,
	)
}

func (r *ChatRepository) getStoredWorkflowViewWithQuerier(
	ctx context.Context,
	q workflowQueryer,
	conversationID, workflowInstanceID, viewerID string,
) (*storedWorkflowView, error) {
	row := q.QueryRow(ctx, `
		SELECT conversation_id, workflow_instance_id, gig_id, quote_id, viewer_id,
		       workflow_version, source_event_id, ribbon_item, detail_card, updated_at
		FROM conversation_workflow_views
		WHERE conversation_id = $1::uuid
		  AND workflow_instance_id = $2::uuid
		  AND viewer_id = $3
		LIMIT 1
	`, conversationID, workflowInstanceID, viewerID)

	var view chatv1.ConversationWorkflowView
	var quoteID sql.NullString
	var ribbonJSON, detailCardJSON string
	var updatedAt time.Time
	if err := row.Scan(
		&view.ConversationId,
		&view.WorkflowInstanceId,
		&view.GigId,
		&quoteID,
		&view.ViewerId,
		&view.WorkflowVersion,
		&view.SourceEventId,
		&ribbonJSON,
		&detailCardJSON,
		&updatedAt,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	if quoteID.Valid {
		view.QuoteId = quoteID.String
	}
	view.RibbonItem = hydrateWorkflowRibbonItem(ribbonJSON)
	view.DetailCard = hydrateWorkflowCard(detailCardJSON)
	view.UpdatedAt = updatedAt.UnixMilli()
	return &storedWorkflowView{
		view:           &view,
		ribbonJSON:     ribbonJSON,
		detailCardJSON: detailCardJSON,
	}, nil
}

func (r *ChatRepository) GetConversationWorkflowViews(
	ctx context.Context,
	conversationID, viewerID string,
) ([]*chatv1.ConversationWorkflowView, error) {
	rows, err := r.db.Query(ctx, `
		SELECT conversation_id, workflow_instance_id, gig_id, quote_id, viewer_id,
		       workflow_version, source_event_id, ribbon_item, detail_card, updated_at
		FROM conversation_workflow_views
		WHERE conversation_id = $1::uuid
		  AND viewer_id = $2
		ORDER BY updated_at DESC, workflow_instance_id ASC
	`, conversationID, viewerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*chatv1.ConversationWorkflowView
	for rows.Next() {
		var view chatv1.ConversationWorkflowView
		var quoteID sql.NullString
		var ribbonJSON, detailCardJSON string
		var updatedAt time.Time
		if err := rows.Scan(
			&view.ConversationId,
			&view.WorkflowInstanceId,
			&view.GigId,
			&quoteID,
			&view.ViewerId,
			&view.WorkflowVersion,
			&view.SourceEventId,
			&ribbonJSON,
			&detailCardJSON,
			&updatedAt,
		); err != nil {
			return nil, err
		}
		if quoteID.Valid {
			view.QuoteId = quoteID.String
		}
		view.RibbonItem = hydrateWorkflowRibbonItem(ribbonJSON)
		view.DetailCard = hydrateWorkflowCard(detailCardJSON)
		view.UpdatedAt = updatedAt.UnixMilli()
		out = append(out, &view)
	}
	return out, rows.Err()
}

func (r *ChatRepository) UpsertConversationWorkflowView(
	ctx context.Context,
	view *chatv1.ConversationWorkflowView,
) (*chatv1.ConversationWorkflowView, bool, error) {
	return r.upsertConversationWorkflowViewWithQuerier(ctx, r.db, view)
}

func (r *ChatRepository) UpsertConversationWorkflowViewTx(
	ctx context.Context,
	tx pgx.Tx,
	view *chatv1.ConversationWorkflowView,
) (*chatv1.ConversationWorkflowView, bool, error) {
	return r.upsertConversationWorkflowViewWithQuerier(ctx, tx, view)
}

func (r *ChatRepository) upsertConversationWorkflowViewWithQuerier(
	ctx context.Context,
	q workflowQueryer,
	view *chatv1.ConversationWorkflowView,
) (*chatv1.ConversationWorkflowView, bool, error) {
	if view == nil {
		return nil, false, errors.New("view is required")
	}
	conversationID := strings.TrimSpace(view.GetConversationId())
	workflowInstanceID := strings.TrimSpace(view.GetWorkflowInstanceId())
	viewerID := strings.TrimSpace(view.GetViewerId())
	sourceEventID := strings.TrimSpace(view.GetSourceEventId())
	if conversationID == "" || workflowInstanceID == "" || viewerID == "" {
		return nil, false, errors.New("conversation_id, workflow_instance_id, and viewer_id are required")
	}
	if sourceEventID == "" {
		return nil, false, errors.New("source_event_id is required")
	}
	if view.GetWorkflowVersion() <= 0 {
		return nil, false, errors.New("workflow_version must be positive")
	}

	ribbonJSON, err := marshalWorkflowRibbonItem(view.GetRibbonItem())
	if err != nil {
		return nil, false, fmt.Errorf("marshal ribbon_item: %w", err)
	}
	detailCardJSON, err := marshalWorkflowCardSnapshot(view.GetDetailCard())
	if err != nil {
		return nil, false, fmt.Errorf("marshal detail_card: %w", err)
	}
	if strings.TrimSpace(ribbonJSON) == "" || strings.TrimSpace(detailCardJSON) == "" {
		return nil, false, errors.New("ribbon_item and detail_card are required")
	}

	existing, err := r.getStoredWorkflowViewWithQuerier(
		ctx,
		q,
		conversationID,
		workflowInstanceID,
		viewerID,
	)
	if err != nil {
		return nil, false, err
	}
	if existing != nil {
		switch resolveMonotonicMutation(
			existing.view.GetWorkflowVersion(),
			existing.view.GetSourceEventId(),
			existing.ribbonJSON,
			existing.detailCardJSON,
			view.GetWorkflowVersion(),
			sourceEventID,
			ribbonJSON,
			detailCardJSON,
		) {
		case mutationNoop:
			return existing.view, false, nil
		case mutationConflict:
			return nil, false, fmt.Errorf(
				"%w: workflow=%s viewer=%s version=%d existing_event=%s incoming_event=%s",
				ErrWorkflowViewConflict,
				workflowInstanceID,
				viewerID,
				view.GetWorkflowVersion(),
				existing.view.GetSourceEventId(),
				sourceEventID,
			)
		}
	}

	now := time.Now().UTC()
	row := q.QueryRow(ctx, `
		INSERT INTO conversation_workflow_views (
			conversation_id, workflow_instance_id, gig_id, quote_id, viewer_id,
			workflow_version, source_event_id, ribbon_item, detail_card, created_at, updated_at
		) VALUES ($1::uuid, $2::uuid, $3, NULLIF($4, ''), $5, $6, $7, $8::jsonb, $9::jsonb, $10, $10)
		ON CONFLICT (conversation_id, workflow_instance_id, viewer_id)
		DO UPDATE SET
			gig_id = EXCLUDED.gig_id,
			quote_id = EXCLUDED.quote_id,
			workflow_version = EXCLUDED.workflow_version,
			source_event_id = EXCLUDED.source_event_id,
			ribbon_item = EXCLUDED.ribbon_item,
			detail_card = EXCLUDED.detail_card,
			updated_at = EXCLUDED.updated_at
		-- Same-version replacements are only allowed for the exact same
		-- workflow event, which keeps replays/repairs idempotent without
		-- letting a different event overwrite current state.
		WHERE conversation_workflow_views.workflow_version < EXCLUDED.workflow_version
		   OR (
		     conversation_workflow_views.workflow_version = EXCLUDED.workflow_version
		     AND conversation_workflow_views.source_event_id::text = EXCLUDED.source_event_id::text
		   )
		RETURNING conversation_id, workflow_instance_id, gig_id, quote_id, viewer_id,
		          workflow_version, source_event_id, updated_at
	`, conversationID, workflowInstanceID, strings.TrimSpace(view.GetGigId()), strings.TrimSpace(view.GetQuoteId()), viewerID,
		view.GetWorkflowVersion(), sourceEventID, ribbonJSON, detailCardJSON, now)

	stored := &chatv1.ConversationWorkflowView{}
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
			existing, loadErr := r.getStoredWorkflowViewWithQuerier(
				ctx,
				q,
				conversationID,
				workflowInstanceID,
				viewerID,
			)
			if loadErr != nil {
				return nil, false, loadErr
			}
			if existing == nil {
				return nil, false, pgx.ErrNoRows
			}
			switch resolveMonotonicMutation(
				existing.view.GetWorkflowVersion(),
				existing.view.GetSourceEventId(),
				existing.ribbonJSON,
				existing.detailCardJSON,
				view.GetWorkflowVersion(),
				sourceEventID,
				ribbonJSON,
				detailCardJSON,
			) {
			case mutationNoop:
				return existing.view, false, nil
			case mutationConflict:
				return nil, false, fmt.Errorf(
					"%w: workflow=%s viewer=%s version=%d existing_event=%s incoming_event=%s",
					ErrWorkflowViewConflict,
					workflowInstanceID,
					viewerID,
					view.GetWorkflowVersion(),
					existing.view.GetSourceEventId(),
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
	stored.RibbonItem = cloneWorkflowRibbonItem(view.GetRibbonItem())
	stored.DetailCard = cloneWorkflowCard(view.GetDetailCard())
	stored.UpdatedAt = updatedAt.UnixMilli()
	return stored, true, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func (r *ChatRepository) scanStoredWorkflowMessageRecord(
	ctx context.Context,
	row rowScanner,
) (*storedWorkflowMessageRecord, error) {
	var msg chatv1.Message
	var messageTypeStr string
	var createdAt, updatedAt time.Time
	var mediaURL, mediaThumbnailURL, contentShareID, profileShareUserID sql.NullString
	var mediaMetadataRaw []byte
	var workflowCardRaw []byte
	var gigID sql.NullString
	var visibleTo, workflowInstanceID, workflowEventID, workflowEventType sql.NullString
	var conversationSeq int64
	var workflowVersion sql.NullInt64
	var content sql.NullString
	var deliveredBy, readBy []string

	if err := row.Scan(
		&msg.Id, &msg.ConversationId, &msg.SenderId, &content, &messageTypeStr,
		&mediaURL, &mediaThumbnailURL, &contentShareID, &profileShareUserID, &mediaMetadataRaw,
		&workflowCardRaw, &gigID, &visibleTo, &workflowInstanceID,
		&workflowEventID, &workflowVersion, &workflowEventType,
		&conversationSeq, &createdAt, &updatedAt,
		&deliveredBy, &readBy,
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
	if profileShareUserID.Valid {
		msg.ProfileShareUserId = profileShareUserID.String
	}
	msg.MediaMetadata = decodeMediaMetadata(mediaMetadataRaw)
	if gigID.Valid {
		msg.GigId = gigID.String
	}
	if visibleTo.Valid && strings.TrimSpace(visibleTo.String) != "" {
		value := strings.TrimSpace(visibleTo.String)
		msg.VisibleToUserId = &value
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
		msg.Sender = &chatv1.UserSummary{Id: msg.SenderId, Username: userInfo.Username}
	} else {
		msg.Sender = &chatv1.UserSummary{Id: msg.SenderId, Username: msg.SenderId}
	}
	return &storedWorkflowMessageRecord{
		Message:          &msg,
		WorkflowCardJSON: strings.TrimSpace(string(workflowCardRaw)),
	}, nil
}

func (r *ChatRepository) loadStoredWorkflowEventMessage(
	ctx context.Context,
	conversationID, workflowEventID, visibleToUserID string,
) (*storedWorkflowMessageRecord, error) {
	return r.loadStoredWorkflowEventMessageWithQuerier(
		ctx,
		r.db,
		conversationID,
		workflowEventID,
		visibleToUserID,
	)
}

func (r *ChatRepository) loadStoredWorkflowEventMessageWithQuerier(
	ctx context.Context,
	q workflowQueryer,
	conversationID, workflowEventID, visibleToUserID string,
) (*storedWorkflowMessageRecord, error) {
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
		WHERE m.conversation_id = $1::uuid
		  AND m.workflow_event_id = $2
	`
	args := []any{conversationID, workflowEventID}
	if strings.TrimSpace(visibleToUserID) == "" {
		query += ` AND m.visible_to_user_id IS NULL`
	} else {
		query += ` AND m.visible_to_user_id = $3`
		args = append(args, visibleToUserID)
	}
	query += `
		ORDER BY m.conversation_seq ASC, m.id ASC
		LIMIT 1
	`
	return r.scanStoredWorkflowMessageRecord(ctx, q.QueryRow(ctx, query, args...))
}

func (r *ChatRepository) InsertWorkflowEventMessage(
	ctx context.Context,
	msg *chatv1.Message,
) (*chatv1.Message, bool, error) {
	return r.insertWorkflowEventMessageWithQuerier(ctx, r.db, msg)
}

func (r *ChatRepository) InsertWorkflowEventMessageTx(
	ctx context.Context,
	tx pgx.Tx,
	msg *chatv1.Message,
) (*chatv1.Message, bool, error) {
	return r.insertWorkflowEventMessageWithQuerier(ctx, tx, msg)
}

func (r *ChatRepository) insertWorkflowEventMessageWithQuerier(
	ctx context.Context,
	q workflowQueryer,
	msg *chatv1.Message,
) (*chatv1.Message, bool, error) {
	if msg == nil {
		return nil, false, errors.New("message is required")
	}
	if strings.TrimSpace(msg.GetConversationId()) == "" {
		return nil, false, errors.New("conversation_id is required")
	}
	if strings.TrimSpace(msg.GetWorkflowInstanceId()) == "" {
		return nil, false, errors.New("workflow_instance_id is required")
	}
	if strings.TrimSpace(msg.GetWorkflowEventId()) == "" {
		return nil, false, errors.New("workflow_event_id is required")
	}
	if msg.GetWorkflowCardSnapshot() == nil {
		return nil, false, errors.New("workflow_card_snapshot is required")
	}
	if msg.GetWorkflowVersion() <= 0 {
		msg.WorkflowVersion = msg.GetWorkflowCardSnapshot().GetVersion()
	}
	if msg.GetWorkflowVersion() <= 0 {
		return nil, false, errors.New("workflow_version is required")
	}
	if strings.TrimSpace(msg.GetWorkflowEventType()) == "" {
		return nil, false, errors.New("workflow_event_type is required")
	}

	msg.MessageType = chatv1.MessageType_MESSAGE_TYPE_WORKFLOW_EVENT
	payload, err := marshalWorkflowCardSnapshot(msg.GetWorkflowCardSnapshot())
	if err != nil {
		return nil, false, err
	}

	existing, err := r.loadStoredWorkflowEventMessageWithQuerier(
		ctx,
		q,
		msg.GetConversationId(),
		msg.GetWorkflowEventId(),
		msg.GetVisibleToUserId(),
	)
	if err != nil {
		return nil, false, err
	}
	if existing != nil {
		if existing.Message.GetWorkflowVersion() == msg.GetWorkflowVersion() &&
			existing.Message.GetWorkflowEventType() == msg.GetWorkflowEventType() &&
			existing.WorkflowCardJSON == strings.TrimSpace(payload) {
			return existing.Message, false, nil
		}
		return nil, false, fmt.Errorf(
			"%w: workflow_event_id=%s workflow=%s",
			ErrWorkflowViewConflict,
			msg.GetWorkflowEventId(),
			msg.GetWorkflowInstanceId(),
		)
	}

	createdAt := time.UnixMilli(msg.GetCreatedAt())
	updatedAt := time.UnixMilli(msg.GetUpdatedAt())
	if msg.GetCreatedAt() == 0 {
		createdAt = time.Now().UTC()
	}
	if msg.GetUpdatedAt() == 0 {
		updatedAt = createdAt
	}

	mediaMetadataJSON := []byte("{}")
	var gigID any
	if v := strings.TrimSpace(msg.GetGigId()); v != "" {
		gigID = v
	}
	var visibleTo any
	if v := strings.TrimSpace(msg.GetVisibleToUserId()); v != "" {
		visibleTo = v
	}

	var appliedID string
	var appliedSeq int64
	if visibleTo != nil {
		err = q.QueryRow(ctx, `
			WITH next_seq AS (
				UPDATE conversations
				SET next_message_seq = next_message_seq + 1,
				    updated_at = NOW()
				WHERE id = $2::uuid
				RETURNING next_message_seq
			)
			INSERT INTO messages (
				id, conversation_id, sender_id, content, message_type, media_metadata,
				workflow_card_snapshot, gig_id, visible_to_user_id, workflow_instance_id,
				workflow_event_id, workflow_version, workflow_event_type, conversation_seq,
				created_at, updated_at
			)
			SELECT $1, $2, $3, '', $4, $5, $6, $7, $8, $9, $10, $11, $12, next_seq.next_message_seq, $13, $14
			FROM next_seq
			ON CONFLICT (conversation_id, workflow_event_id, visible_to_user_id)
			WHERE workflow_event_id IS NOT NULL AND visible_to_user_id IS NOT NULL
			DO NOTHING
			RETURNING id, conversation_seq
		`, msg.Id, msg.ConversationId, msg.SenderId, msg.MessageType.String(), mediaMetadataJSON,
			payload, gigID, visibleTo, msg.GetWorkflowInstanceId(), msg.GetWorkflowEventId(),
			msg.GetWorkflowVersion(), msg.GetWorkflowEventType(), createdAt, updatedAt).Scan(&appliedID, &appliedSeq)
	} else {
		err = q.QueryRow(ctx, `
			WITH next_seq AS (
				UPDATE conversations
				SET next_message_seq = next_message_seq + 1,
				    updated_at = NOW()
				WHERE id = $2::uuid
				RETURNING next_message_seq
			)
			INSERT INTO messages (
				id, conversation_id, sender_id, content, message_type, media_metadata,
				workflow_card_snapshot, gig_id, workflow_instance_id,
				workflow_event_id, workflow_version, workflow_event_type, conversation_seq,
				created_at, updated_at
			)
			SELECT $1, $2, $3, '', $4, $5, $6, $7, $8, $9, $10, $11, next_seq.next_message_seq, $12, $13
			FROM next_seq
			ON CONFLICT (conversation_id, workflow_event_id)
			WHERE workflow_event_id IS NOT NULL AND visible_to_user_id IS NULL
			DO NOTHING
			RETURNING id, conversation_seq
		`, msg.Id, msg.ConversationId, msg.SenderId, msg.MessageType.String(), mediaMetadataJSON,
			payload, gigID, msg.GetWorkflowInstanceId(), msg.GetWorkflowEventId(),
			msg.GetWorkflowVersion(), msg.GetWorkflowEventType(), createdAt, updatedAt).Scan(&appliedID, &appliedSeq)
	}
	applied := true
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			return nil, false, err
		}
		applied = false
	}

	stored, err := r.loadStoredWorkflowEventMessageWithQuerier(
		ctx,
		q,
		msg.GetConversationId(),
		msg.GetWorkflowEventId(),
		msg.GetVisibleToUserId(),
	)
	if err != nil {
		return nil, false, err
	}
	if stored == nil {
		return nil, false, pgx.ErrNoRows
	}
	if applied {
		stored.Message.ConversationSeq = appliedSeq
	}
	_ = appliedID
	return stored.Message, applied, nil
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

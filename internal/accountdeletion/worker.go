package accountdeletion

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/neosenth/vihi-chat-service/internal/repository"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/rs/zerolog/log"
)

const (
	eventTypePurgeRequested   = "vihi.user.account_deletion.purge_requested"
	eventTypeCleanupCompleted = "vihi.user.account_deletion.cleanup_completed"
	serviceName               = "chat"
	userEventsStream          = "USER_CHAT_EVENTS"
)

type Worker struct {
	repo    *repository.ChatRepository
	servers []string
	token   string
	subject string
	durable string
	nc      *nats.Conn
	sub     *nats.Subscription
}

func NewWorker(repo *repository.ChatRepository, servers []string, token, subject string) *Worker {
	return &Worker{
		repo:    repo,
		servers: servers,
		token:   token,
		subject: subject,
		durable: "vihi-chat-service-account-deletion",
	}
}

func (w *Worker) Start(ctx context.Context) error {
	if w == nil || w.repo == nil || len(w.servers) == 0 || strings.TrimSpace(w.subject) == "" {
		return nil
	}
	natsOpts := []nats.Option{nats.Name("vihi-chat-service-account-deletion")}
	if token := strings.TrimSpace(w.token); token != "" {
		natsOpts = append(natsOpts, nats.Token(token))
	}
	nc, err := nats.Connect(strings.Join(w.servers, ","), natsOpts...)
	if err != nil {
		return fmt.Errorf("connect nats: %w", err)
	}
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return fmt.Errorf("jetstream: %w", err)
	}
	sub, err := js.PullSubscribe(w.subject, w.durable, nats.BindStream(userEventsStream), nats.ManualAck())
	if err != nil {
		nc.Close()
		return fmt.Errorf("subscribe: %w", err)
	}
	w.nc = nc
	w.sub = sub
	go w.run(ctx, js)
	go func() {
		<-ctx.Done()
		w.Stop()
	}()
	return nil
}

func (w *Worker) Stop() {
	if w.sub != nil {
		_ = w.sub.Drain()
	}
	if w.nc != nil {
		w.nc.Close()
	}
}

func (w *Worker) run(ctx context.Context, js nats.JetStreamContext) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		fetchCtx, cancel := context.WithTimeout(ctx, time.Second)
		msgs, err := w.sub.Fetch(1, nats.Context(fetchCtx))
		cancel()
		if err != nil {
			// Empty-queue pull: NATS returns ErrTimeout, and the per-fetch
			// context deadline surfaces as context.DeadlineExceeded — both are
			// benign "no work right now" signals, not failures.
			if errors.Is(err, nats.ErrTimeout) ||
				errors.Is(err, context.DeadlineExceeded) ||
				strings.Contains(err.Error(), "timeout") {
				continue
			}
			log.Error().Err(err).Msg("account deletion fetch failed")
			time.Sleep(time.Second)
			continue
		}
		for _, msg := range msgs {
			done := make(chan struct{})
			go keepMessageInProgress(ctx, msg, done)
			err := w.handleMessage(ctx, js, msg)
			close(done)
			if err != nil {
				log.Error().Err(err).Msg("account deletion chat cleanup failed")
				_ = msg.Nak()
				continue
			}
			_ = msg.Ack()
		}
	}
}

func keepMessageInProgress(ctx context.Context, msg *nats.Msg, done <-chan struct{}) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case <-ticker.C:
			_ = msg.InProgress()
		}
	}
}

type cloudEvent struct {
	SpecVersion string          `json:"specversion"`
	Type        string          `json:"type"`
	Source      string          `json:"source"`
	ID          string          `json:"id"`
	Time        time.Time       `json:"time"`
	Data        json.RawMessage `json:"data"`
}

type deletionPayload struct {
	UserID        string `json:"user_id"`
	DeletionJobID string `json:"deletion_job_id"`
}

func (w *Worker) handleMessage(ctx context.Context, js nats.JetStreamContext, msg *nats.Msg) error {
	var envelope cloudEvent
	if err := json.Unmarshal(msg.Data, &envelope); err != nil {
		return fmt.Errorf("unmarshal cloudevent: %w", err)
	}
	if envelope.Type != eventTypePurgeRequested {
		return nil
	}
	var payload deletionPayload
	if err := json.Unmarshal(envelope.Data, &payload); err != nil {
		return fmt.Errorf("unmarshal deletion payload: %w", err)
	}
	jobID, err := uuid.Parse(payload.DeletionJobID)
	if err != nil {
		return fmt.Errorf("parse deletion_job_id: %w", err)
	}
	userID, err := uuid.Parse(payload.UserID)
	if err != nil {
		return fmt.Errorf("parse user_id: %w", err)
	}
	if err := w.repo.PurgeAccountDeletionData(ctx, userID.String()); err != nil {
		return err
	}
	return publishCleanupCompleted(ctx, js, w.subject, userID, jobID)
}

func publishCleanupCompleted(ctx context.Context, js nats.JetStreamContext, subject string, userID, jobID uuid.UUID) error {
	eventID := uuid.NewString()
	aggregateKey := "account_deletion:" + jobID.String()
	data, err := json.Marshal(map[string]any{
		"event_id":        eventID,
		"aggregate_key":   aggregateKey,
		"user_id":         userID.String(),
		"deletion_job_id": jobID.String(),
		"service_name":    serviceName,
		"completed_at":    time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return err
	}
	body, err := json.Marshal(cloudEvent{
		SpecVersion: "1.0",
		Type:        eventTypeCleanupCompleted,
		Source:      "/services/chat-service",
		ID:          eventID,
		Time:        time.Now().UTC(),
		Data:        data,
	})
	if err != nil {
		return err
	}
	_, err = js.PublishMsg(&nats.Msg{
		Subject: subject,
		Data:    body,
		Header: nats.Header{
			"X-Message-Key": []string{aggregateKey},
			"Nats-Msg-Id":   []string{eventID},
		},
	}, nats.Context(ctx))
	return err
}

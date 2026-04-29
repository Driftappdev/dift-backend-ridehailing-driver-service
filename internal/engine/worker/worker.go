package worker

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"
)

type Publisher interface {
	Publish(ctx context.Context, key, value []byte) error
}

type InboxHandler interface {
	Handle(ctx context.Context, eventType string, payload []byte) error
}

type NoopInboxHandler struct{}

func (NoopInboxHandler) Handle(ctx context.Context, eventType string, payload []byte) error {
	_ = ctx
	_ = eventType
	_ = payload
	return nil
}

type Config struct {
	OutboxInterval time.Duration
	InboxInterval  time.Duration
	BatchSize      int
	MaxRetry       int
}

func (c Config) withDefaults() Config {
	if c.OutboxInterval <= 0 {
		c.OutboxInterval = 2 * time.Second
	}
	if c.InboxInterval <= 0 {
		c.InboxInterval = 3 * time.Second
	}
	if c.BatchSize <= 0 {
		c.BatchSize = 50
	}
	if c.MaxRetry <= 0 {
		c.MaxRetry = 8
	}
	return c
}

type Worker struct {
	db        *sql.DB
	publisher Publisher
	handler   InboxHandler
	logger    *slog.Logger
	cfg       Config
}

type inboxEvent struct {
	eventID    string
	eventType  string
	payload    []byte
	retryCount int
}

func New(db *sql.DB, publisher Publisher, handler InboxHandler, logger *slog.Logger, cfg Config) *Worker {
	if handler == nil {
		handler = NoopInboxHandler{}
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Worker{db: db, publisher: publisher, handler: handler, logger: logger, cfg: cfg.withDefaults()}
}

func (w *Worker) Start(ctx context.Context) {
	outboxTicker := time.NewTicker(w.cfg.OutboxInterval)
	inboxTicker := time.NewTicker(w.cfg.InboxInterval)
	defer outboxTicker.Stop()
	defer inboxTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-outboxTicker.C:
			if err := w.processOutbox(ctx); err != nil {
				w.logger.Error("outbox worker failed", "error", err)
			}
		case <-inboxTicker.C:
			if err := w.processInbox(ctx); err != nil {
				w.logger.Error("inbox worker failed", "error", err)
			}
		}
	}
}

func (w *Worker) processOutbox(ctx context.Context) error {
	if w.publisher == nil {
		return nil
	}
	rows, err := w.db.QueryContext(ctx, `
		SELECT id::text, aggregate_id, event_type, payload, retry_count
		FROM driver_outbox_events
		WHERE published_at IS NULL
		ORDER BY created_at ASC
		LIMIT $1`, w.cfg.BatchSize)
	if err != nil {
		return err
	}
	defer rows.Close()

	type item struct {
		id          string
		aggregateID string
		eventType   string
		payload     []byte
		retryCount  int
	}
	batch := make([]item, 0, w.cfg.BatchSize)
	for rows.Next() {
		var it item
		if err := rows.Scan(&it.id, &it.aggregateID, &it.eventType, &it.payload, &it.retryCount); err != nil {
			return err
		}
		batch = append(batch, it)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	now := time.Now().UTC()
	for _, it := range batch {
		err := w.publisher.Publish(ctx, []byte(it.aggregateID), it.payload)
		if err == nil {
			_, _ = w.db.ExecContext(ctx, `UPDATE driver_outbox_events SET published_at = $2 WHERE id = $1`, it.id, now)
			continue
		}
		nextRetry := it.retryCount + 1
		if nextRetry >= w.cfg.MaxRetry {
			_ = w.deadLetterOutbox(ctx, it.id, it.aggregateID, it.eventType, it.payload, nextRetry, err)
			continue
		}
		_, _ = w.db.ExecContext(ctx, `
			UPDATE driver_outbox_events
			SET retry_count = $2, last_error = $3
			WHERE id = $1`, it.id, nextRetry, err.Error())
	}
	return nil
}

func (w *Worker) deadLetterOutbox(ctx context.Context, id, aggregateID, eventType string, payload []byte, retryCount int, cause error) error {
	_, err := w.db.ExecContext(ctx, `
		INSERT INTO driver_outbox_dead_letters
		(event_id, aggregate_id, event_type, payload, retry_count, error_message, dead_lettered_at)
		VALUES ($1, $2, $3, $4::jsonb, $5, $6, NOW())
		ON CONFLICT (event_id) DO NOTHING`,
		id, aggregateID, eventType, string(payload), retryCount, cause.Error(),
	)
	if err != nil {
		return err
	}
	_, err = w.db.ExecContext(ctx, `
		UPDATE driver_outbox_events
		SET retry_count = $2, last_error = $3, dead_lettered_at = NOW()
		WHERE id = $1`, id, retryCount, cause.Error())
	return err
}

func (w *Worker) processInbox(ctx context.Context) error {
	rows, err := w.db.QueryContext(ctx, `
		SELECT event_id, event_type, payload, retry_count
		FROM driver_inbox_events
		WHERE processed_at IS NULL AND status IN ('RECEIVED','RETRY')
		ORDER BY received_at ASC
		LIMIT $1`, w.cfg.BatchSize)
	if err != nil {
		return err
	}
	defer rows.Close()

	batch := make([]inboxEvent, 0, w.cfg.BatchSize)
	for rows.Next() {
		var it inboxEvent
		if err := rows.Scan(&it.eventID, &it.eventType, &it.payload, &it.retryCount); err != nil {
			return err
		}
		batch = append(batch, it)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	for _, it := range batch {
		if err := w.handler.Handle(ctx, it.eventType, it.payload); err != nil {
			nextRetry := it.retryCount + 1
			if nextRetry >= w.cfg.MaxRetry {
				if err := w.deadLetterInbox(ctx, it, err); err != nil {
					w.logger.Error("failed dead-letter inbox event", "event_id", it.eventID, "error", err)
				}
				continue
			}
			_, _ = w.db.ExecContext(ctx, `
				UPDATE driver_inbox_events
				SET retry_count = $2, status = 'RETRY', error_message = $3
				WHERE event_id = $1`, it.eventID, nextRetry, err.Error())
			continue
		}
		_, _ = w.db.ExecContext(ctx, `
			UPDATE driver_inbox_events
			SET processed_at = NOW(), status = 'PROCESSED', error_message = NULL
			WHERE event_id = $1`, it.eventID)
	}
	return nil
}

func (w *Worker) deadLetterInbox(ctx context.Context, it inboxEvent, cause error) error {
	var pretty json.RawMessage = it.payload
	_, err := w.db.ExecContext(ctx, `
		INSERT INTO driver_inbox_dead_letters
		(event_id, event_type, payload, retry_count, error_message, dead_lettered_at)
		VALUES ($1, $2, $3::jsonb, $4, $5, NOW())
		ON CONFLICT (event_id) DO NOTHING`,
		it.eventID, it.eventType, string(pretty), it.retryCount+1, cause.Error())
	if err != nil {
		return fmt.Errorf("insert inbox dead letter: %w", err)
	}
	_, err = w.db.ExecContext(ctx, `
		UPDATE driver_inbox_events
		SET retry_count = $2, status = 'DEAD_LETTER', error_message = $3
		WHERE event_id = $1`, it.eventID, it.retryCount+1, cause.Error())
	return err
}

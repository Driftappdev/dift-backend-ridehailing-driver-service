package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	engine "dift_backend_go/driver-service/internal/engine"
)

type Publisher interface {
	Publish(ctx context.Context, key, value []byte) error
}

type Relay struct {
	db        *sql.DB
	publisher Publisher
}

func NewRelay(db *sql.DB, publisher Publisher) *Relay {
	return &Relay{db: db, publisher: publisher}
}

func (r *Relay) FlushOnce(ctx context.Context, batchSize int) error {
	if batchSize <= 0 {
		batchSize = 100
	}

	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}

	rows, err := tx.QueryContext(ctx, `
	SELECT id, aggregate_id, event_type, payload
	FROM driver_outbox_events
	WHERE published_at IS NULL
	ORDER BY created_at ASC
	LIMIT $1
	FOR UPDATE SKIP LOCKED`, batchSize)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	defer rows.Close()

	type row struct {
		id          string
		aggregateID string
		eventType   string
		payload     []byte
	}
	items := make([]row, 0, batchSize)
	for rows.Next() {
		var it row
		if err := rows.Scan(&it.id, &it.aggregateID, &it.eventType, &it.payload); err != nil {
			_ = tx.Rollback()
			return err
		}
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		_ = tx.Rollback()
		return err
	}

	now := time.Now().UTC()
	for _, it := range items {
		outbound := map[string]any{
			"event_id":     it.id,
			"aggregate_id": it.aggregateID,
			"event_type":   it.eventType,
			"payload":      json.RawMessage(it.payload),
			"published_at": now,
		}
		body, err := json.Marshal(outbound)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
		if err := r.publisher.Publish(ctx, []byte(it.aggregateID), body); err != nil {
			_, _ = tx.ExecContext(ctx, `UPDATE driver_outbox_events SET retry_count = retry_count + 1, last_error = $2 WHERE id = $1`, it.id, err.Error())
			_ = tx.Rollback()
			return fmt.Errorf("publish outbox event %s: %w", it.id, err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE driver_outbox_events SET published_at = $2 WHERE id = $1`, it.id, now); err != nil {
			_ = tx.Rollback()
			return err
		}
	}

	return tx.Commit()
}

func (r *Relay) FlushWithBreaker(ctx context.Context, flusher *engine.OutboxFlusher, batchSize int) error {
	if flusher == nil {
		return fmt.Errorf("nil flusher")
	}
	return r.FlushOnce(ctx, batchSize)
}

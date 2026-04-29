package event

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/nats-io/nats.go"
)

type EventBusPublisher interface {
	Publish(ctx context.Context, key, value []byte) error
	Close() error
}

type event_busPublisher struct {
	conn   *nats.Conn
	logger *slog.Logger
	topic  string
}

func NewEventBusPublisher(brokers []string, topic string, logger *slog.Logger) EventBusPublisher {
	url := "nats://localhost:4222"
	if len(brokers) > 0 {
		url = normalizeNATSURL(brokers[0])
	}
	nc, err := nats.Connect(url, nats.Name("driver-service-event-publisher"))
	if err != nil {
		panic(fmt.Sprintf("failed to connect nats: %v", err))
	}
	return &event_busPublisher{conn: nc, logger: logger.With(slog.String("component", "nats_publisher"), slog.String("subject", topic)), topic: topic}
}

func (k *event_busPublisher) Publish(ctx context.Context, key, value []byte) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	hdr := nats.Header{}
	if len(key) > 0 {
		hdr.Set("x-event-key", string(key))
	}
	err := k.conn.PublishMsg(&nats.Msg{Subject: k.topic, Header: hdr, Data: value})
	if err != nil {
		k.logger.Error("Failed to publish event", slog.Any("error", err))
		return err
	}
	k.logger.Debug("event published", slog.String("key", string(key)))
	return nil
}

func (k *event_busPublisher) Close() error {
	if k.conn != nil {
		k.conn.Flush()
		k.conn.Close()
	}
	return nil
}

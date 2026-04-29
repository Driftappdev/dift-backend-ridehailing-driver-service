package event

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
)

// MessageHandler remains unchanged to preserve existing business adapters.
type MessageHandler func(ctx context.Context, msg Message) error

type EventBusConsumer interface {
	Start(ctx context.Context, handler MessageHandler)
	Close() error
}

type event_busConsumer struct {
	conn    *nats.Conn
	sub     *nats.Subscription
	logger  *slog.Logger
	topic   string
	groupID string
}

func NewEventBusConsumer(brokers []string, topic, groupID string, logger *slog.Logger) EventBusConsumer {
	url := "nats://localhost:4222"
	if len(brokers) > 0 {
		url = normalizeNATSURL(brokers[0])
	}
	nc, err := nats.Connect(url, nats.Name("driver-service-event-consumer"))
	if err != nil {
		panic(fmt.Sprintf("failed to connect nats: %v", err))
	}
	return &event_busConsumer{conn: nc, logger: logger.With(slog.String("component", "nats_consumer"), slog.String("subject", topic)), topic: topic, groupID: groupID}
}

func (k *event_busConsumer) Start(ctx context.Context, handler MessageHandler) {
	go func() {
		queue := k.groupID
		if queue == "" {
			queue = "driver-service"
		}
		sub, err := k.conn.QueueSubscribe(k.topic, queue, func(msg *nats.Msg) {
			km := Message{Topic: msg.Subject, Key: []byte(msg.Header.Get("x-event-key")), Value: msg.Data, Time: time.Now()}
			if err := handler(ctx, km); err != nil {
				k.logger.Error("Failed to handle event", slog.Any("error", err))
			}
		})
		if err != nil {
			k.logger.Error("Failed to subscribe subject", slog.Any("error", err))
			return
		}
		k.sub = sub
		<-ctx.Done()
		_ = sub.Unsubscribe()
	}()
	k.logger.Info("NATS consumer started")
}

func (k *event_busConsumer) Close() error {
	if k.sub != nil {
		_ = k.sub.Unsubscribe()
	}
	if k.conn != nil {
		k.conn.FlushTimeout(2 * time.Second)
		k.conn.Close()
	}
	return nil
}

func normalizeNATSURL(addr string) string {
	if addr == "" {
		return "nats://localhost:4222"
	}
	if len(addr) >= 7 && (addr[:7] == "nats://" || addr[:6] == "tls://") {
		return addr
	}
	return "nats://" + addr
}

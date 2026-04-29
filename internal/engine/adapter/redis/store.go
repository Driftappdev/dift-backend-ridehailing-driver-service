package redisadapter

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	engine "dift_backend_go/driver-service/internal/engine"
	"github.com/redis/go-redis/v9"
)

type Store struct {
	client *redis.Client
}

func NewStore(client *redis.Client) *Store {
	return &Store{client: client}
}

func (s *Store) SetIfAbsent(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	return s.client.SetNX(ctx, "idem:"+key, "1", ttl).Result()
}

type lockToken struct {
	resource string
	value    string
}

func (t lockToken) Value() string { return t.value }

func (s *Store) Acquire(ctx context.Context, resource string, ttl time.Duration) (engine.LockToken, error) {
	token, err := randomToken()
	if err != nil {
		return nil, err
	}
	ok, err := s.client.SetNX(ctx, resource, token, ttl).Result()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, engine.ErrLockAcquireFailed
	}
	return lockToken{resource: resource, value: token}, nil
}

func (s *Store) Release(ctx context.Context, token engine.LockToken) error {
	t, ok := token.(lockToken)
	if !ok {
		return fmt.Errorf("unexpected token implementation")
	}
	current, err := s.client.Get(ctx, t.resource).Result()
	if err == redis.Nil {
		return nil
	}
	if err != nil {
		return err
	}
	if current != t.value {
		return nil
	}
	return s.client.Del(ctx, t.resource).Err()
}

func randomToken() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

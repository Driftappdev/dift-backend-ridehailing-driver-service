package cacheadapter

import (
	"context"

	cacheintegration "dift_backend_go/driver-service/internal/integration/cache"
	cacheport "dift_backend_go/driver-service/internal/interface/cache"
)

// StoreAdapter bridges cache integration implementation to cache port.
type StoreAdapter struct {
	store cacheintegration.Store
}

var _ cacheport.Store = (*StoreAdapter)(nil)

func NewStoreAdapter(store cacheintegration.Store) *StoreAdapter {
	return &StoreAdapter{store: store}
}

func (a *StoreAdapter) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return a.store.Get(ctx, key)
}

func (a *StoreAdapter) Set(ctx context.Context, key string, value []byte, ttlSeconds int64) error {
	return a.store.Set(ctx, key, value, ttlSeconds)
}

func (a *StoreAdapter) Delete(ctx context.Context, key string) error {
	return a.store.Delete(ctx, key)
}

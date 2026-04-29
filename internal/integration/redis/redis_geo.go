package geo

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

type RedisGeoRepository struct {
	client *redis.Client
	logger *slog.Logger
	geoKey string // e.g., "driver_locations"
	tsKey  string // e.g., "driver_timestamps"
}

// NewRedisGeoRepository constructor
func NewRedisGeoRepository(client *redis.Client, logger *slog.Logger, geoKey string) *RedisGeoRepository {
	return &RedisGeoRepository{
		client: client,
		logger: logger.With(slog.String("component", "redis_geo_repository")),
		geoKey: geoKey,
		tsKey:  fmt.Sprintf("%s:timestamps", geoKey),
	}
}

// UpdateDriverLocation updates driver location and timestamp in Redis (GEO + HSET)
func (r *RedisGeoRepository) UpdateDriverLocation(ctx context.Context, driverID string, latitude, longitude float64, timestamp time.Time) error {
	opLog := r.logger.With(slog.String("driver_id", driverID))

	// Context timeout
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	// Validate coordinates
	if latitude < -90 || latitude > 90 || longitude < -180 || longitude > 180 {
		return fmt.Errorf("invalid coordinates: lat=%.6f, lng=%.6f", latitude, longitude)
	}

	// GEOADD
	if err := r.client.GeoAdd(ctx, r.geoKey, &redis.GeoLocation{
		Name:      driverID,
		Latitude:  latitude,
		Longitude: longitude,
	}).Err(); err != nil {
		opLog.Error("Failed to GEOADD location", slog.Any("error", err))
		return fmt.Errorf("geoadd failed: %w", err)
	}

	// HSET timestamp
	if err := r.client.HSet(ctx, r.tsKey, driverID, timestamp.Unix()).Err(); err != nil {
		opLog.Error("Failed to set driver timestamp", slog.Any("error", err))
		return fmt.Errorf("hset timestamp failed: %w", err)
	}

	opLog.Debug("Driver location updated in Redis Geo",
		slog.Float64("lat", latitude),
		slog.Float64("lng", longitude),
		slog.Int64("timestamp", timestamp.Unix()),
	)

	// TODO: Increment metrics counter (Prometheus/OpenTelemetry)
	// e.g., metrics.DriverLocationUpdates.Inc()

	return nil
}

// GetDriverLocation retrieves driver location and timestamp from Redis
func (r *RedisGeoRepository) GetDriverLocation(ctx context.Context, driverID string) (lat, lng float64, ts time.Time, err error) {
	opLog := r.logger.With(slog.String("driver_id", driverID))

	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	pos, err := r.client.GeoPos(ctx, r.geoKey, driverID).Result()
	if err != nil {
		opLog.Error("Failed to get driver location", slog.Any("error", err))
		return 0, 0, time.Time{}, fmt.Errorf("geo pos failed: %w", err)
	}
	if len(pos) == 0 || pos[0] == nil {
		return 0, 0, time.Time{}, fmt.Errorf("driver location not found")
	}

	lat = pos[0].Latitude
	lng = pos[0].Longitude

	tsUnix, err := r.client.HGet(ctx, r.tsKey, driverID).Int64()
	if err != nil {
		opLog.Warn("Failed to get driver timestamp, returning zero time", slog.Any("error", err))
		ts = time.Time{}
	} else {
		ts = time.Unix(tsUnix, 0)
	}

	opLog.Debug("Driver location retrieved from Redis Geo",
		slog.Float64("lat", lat),
		slog.Float64("lng", lng),
		slog.Int64("timestamp", ts.Unix()),
	)

	return lat, lng, ts, nil
}

// Optional: DeleteDriverLocation removes driver location from Redis (for cleanup/offline)
func (r *RedisGeoRepository) DeleteDriverLocation(ctx context.Context, driverID string) error {
	opLog := r.logger.With(slog.String("driver_id", driverID))
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	if err := r.client.ZRem(ctx, r.geoKey, driverID).Err(); err != nil {
		opLog.Error("Failed to remove driver from GEO set", slog.Any("error", err))
		return fmt.Errorf("geo remove failed: %w", err)
	}
	if err := r.client.HDel(ctx, r.tsKey, driverID).Err(); err != nil {
		opLog.Error("Failed to remove driver timestamp", slog.Any("error", err))
		return fmt.Errorf("hdel timestamp failed: %w", err)
	}

	opLog.Info("Driver location deleted from Redis Geo")
	return nil
}

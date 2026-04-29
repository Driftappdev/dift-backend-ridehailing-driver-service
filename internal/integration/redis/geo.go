package geo

import (
	"context"
	"time"
)

// GeoRepository คือ Interface (สัญญา) สำหรับการอัปเดตตำแหน่ง
type GeoRepository interface {
	UpdateDriverLocation(ctx context.Context, driverID string, latitude, longitude float64, timestamp time.Time) error
	GetDriverLocation(ctx context.Context, driverID string) (lat, lng float64, ts time.Time, err error)
}

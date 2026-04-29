package directionsport

import (
	"context"

	"dift_backend_go/driver-service/internal/model"
)

type RouteClientPort interface {
	CalculateDriverToPickup(ctx context.Context, driverLocation model.LocationUpdate, pickup model.DriverAssignment) (distanceKm float64, durationSec int32, routeID string, err error)
}

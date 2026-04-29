package directionsadapter

import (
	"context"
	"fmt"

	"dift_backend_go/driver-service/internal/integration/directions"
	directionsport "dift_backend_go/driver-service/internal/interface/directions"
	"dift_backend_go/driver-service/internal/model"
)

type RouteClientAdapter struct {
	client directions.Client
}

var _ directionsport.RouteClientPort = (*RouteClientAdapter)(nil)

func NewRouteClientAdapter(client directions.Client) *RouteClientAdapter {
	return &RouteClientAdapter{client: client}
}

func (a *RouteClientAdapter) CalculateDriverToPickup(ctx context.Context, driverLocation model.LocationUpdate, pickup model.DriverAssignment) (float64, int32, string, error) {
	if a == nil || a.client == nil {
		return 0, 0, "", nil
	}
	return a.client.CalculateRoute(
		ctx,
		fmt.Sprintf("%.6f,%.6f", driverLocation.Latitude, driverLocation.Longitude),
		fmt.Sprintf("%.6f,%.6f", pickup.PickupLat, pickup.PickupLng),
		"",
	)
}

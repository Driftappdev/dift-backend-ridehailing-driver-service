package driverport

import (
	"context"

	"dift_backend_go/driver-service/internal/model"
)

type DriverServicePort interface {
	ProcessMatchingAssignment(ctx context.Context, input model.DriverAssignment) error
	ProcessDriverDecision(ctx context.Context, input model.DriverDecision) error
	ProcessPassengerCancel(ctx context.Context, input model.PassengerCancel) error
	SetDriverOnline(ctx context.Context, driverID string, online bool) error
	IsDriverOnline(driverID string) bool
	GetAllOnlineDrivers() []string
}

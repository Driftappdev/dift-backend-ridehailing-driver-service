package eventproducerport

import (
	"context"

	"dift_backend_go/driver-service/internal/model"
)

type EventProducerPort interface {
	PublishAssignmentNotice(ctx context.Context, input model.DriverAssignmentNotice) error
	PublishOrderDecision(ctx context.Context, input model.DriverDecision) error
	PublishOrderCancelled(ctx context.Context, input model.DriverCancelResult) error
	Close() error
}

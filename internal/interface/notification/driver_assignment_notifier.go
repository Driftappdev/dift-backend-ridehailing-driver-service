package notificationport

import (
	"context"

	"dift_backend_go/driver-service/internal/model"
)

type DriverAssignmentNotifier interface {
	NotifyDriverAssignment(ctx context.Context, input model.DriverAssignmentNotice) error
}

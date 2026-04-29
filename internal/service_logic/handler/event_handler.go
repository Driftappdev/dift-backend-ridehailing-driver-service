package handler

import (
	"context"

	eventdto "dift_backend_go/driver-service/internal/dto/event"
	driverport "dift_backend_go/driver-service/internal/interface/service/driver"
	eventmapper "dift_backend_go/driver-service/internal/mapper/event"
)

type EventHandler struct {
	service driverport.DriverServicePort
}

func NewEventHandler(service driverport.DriverServicePort) *EventHandler {
	return &EventHandler{service: service}
}

func (h *EventHandler) HandleMatchingAssignment(ctx context.Context, input eventdto.DriverAssignmentDTO) error {
	return h.service.ProcessMatchingAssignment(ctx, eventmapper.AssignmentModelFromDTO(input))
}

func (h *EventHandler) HandleDriverDecision(ctx context.Context, input eventdto.DriverDecisionDTO) error {
	return h.service.ProcessDriverDecision(ctx, eventmapper.DecisionModelFromDTO(input))
}

func (h *EventHandler) HandlePassengerCancel(ctx context.Context, input eventdto.PassengerCancelDTO) error {
	return h.service.ProcessPassengerCancel(ctx, eventmapper.PassengerCancelModelFromDTO(input))
}

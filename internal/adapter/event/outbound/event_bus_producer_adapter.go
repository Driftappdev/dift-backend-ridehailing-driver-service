package outbound

import (
	"context"
	"encoding/json"

	"dift_backend_go/driver-service/internal/integration/event"
	eventproducerport "dift_backend_go/driver-service/internal/interface/event_producer"
	pbmapper "dift_backend_go/driver-service/internal/mapper/pb"
	"dift_backend_go/driver-service/internal/model"
	notificationeventpb "dift_backend_go/notification-service/proto/pb/notification_eventpb"
)

type EventBusEventProducerAdapter struct {
	matchingPublisher    event.EventBusPublisher
	orderUpdatePublisher event.EventBusPublisher
	cancelPublisher      event.EventBusPublisher
}

var _ eventproducerport.EventProducerPort = (*EventBusEventProducerAdapter)(nil)

func NewEventBusEventProducerAdapter(
	matchingPublisher event.EventBusPublisher,
	orderUpdatePublisher event.EventBusPublisher,
	cancelPublisher event.EventBusPublisher,
) *EventBusEventProducerAdapter {
	return &EventBusEventProducerAdapter{
		matchingPublisher:    matchingPublisher,
		orderUpdatePublisher: orderUpdatePublisher,
		cancelPublisher:      cancelPublisher,
	}
}

func (a *EventBusEventProducerAdapter) PublishAssignmentNotice(ctx context.Context, input model.DriverAssignmentNotice) error {
	if a.matchingPublisher == nil {
		return nil
	}
	msg := &notificationeventpb.MatchingEvent{
		RouteId: input.RouteID,
		UserId:  input.UserID,
		Status:  input.Status,
		Driver: &notificationeventpb.DriverInfo{
			DriverId: input.DriverID,
			Name:     input.DriverID,
		},
		PickupLocation: &notificationeventpb.Location{
			Lat:     input.PickupLat,
			Lng:     input.PickupLng,
			Address: input.PickupAddress,
		},
		DropoffLocation: &notificationeventpb.Location{
			Lat:     input.DropoffLat,
			Lng:     input.DropoffLng,
			Address: input.DropoffAddress,
		},
		Price:                   input.Price,
		DistanceDriverToPickup:  input.DistanceDriverToPickup,
		DistancePickupToDropoff: input.DistancePickupToDropoff,
		DurationTotalSec:        input.DurationTotalSec,
		Timestamp:               input.TimestampUnix,
	}
	data, err := pbmapper.MustMarshalProto(msg)
	if err != nil {
		return err
	}
	return a.matchingPublisher.Publish(ctx, []byte(input.RouteID), data)
}

func (a *EventBusEventProducerAdapter) PublishOrderDecision(ctx context.Context, input model.DriverDecision) error {
	if a.orderUpdatePublisher == nil {
		return nil
	}
	outbound := map[string]any{
		"route_id":  input.RouteID,
		"driver_id": input.DriverID,
		"action":    input.Action,
		"reason":    input.Reason,
		"timestamp": input.TimestampUnix,
	}
	data, err := json.Marshal(outbound)
	if err != nil {
		return err
	}
	return a.orderUpdatePublisher.Publish(ctx, []byte(input.RouteID), data)
}

func (a *EventBusEventProducerAdapter) PublishOrderCancelled(ctx context.Context, input model.DriverCancelResult) error {
	if a.cancelPublisher == nil {
		return nil
	}
	msg := pbmapper.DriverCancelResponsePBFromModel(input)
	data, err := pbmapper.MustMarshalProto(msg)
	if err != nil {
		return err
	}
	return a.cancelPublisher.Publish(ctx, []byte(input.OrderID), data)
}

func (a *EventBusEventProducerAdapter) Close() error {
	if a.matchingPublisher != nil {
		_ = a.matchingPublisher.Close()
	}
	if a.cancelPublisher != nil {
		_ = a.cancelPublisher.Close()
	}
	if a.orderUpdatePublisher != nil {
		_ = a.orderUpdatePublisher.Close()
	}
	return nil
}

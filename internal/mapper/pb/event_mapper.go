package pbmapper

import (
	"strings"
	"time"

	eventdto "dift_backend_go/driver-service/internal/dto/event"
	"dift_backend_go/driver-service/internal/model"
	drivercancelpb "dift_backend_go/driver-service/proto/drivercancelpb"
	matchingeventpb "dift_backend_go/driver-service/proto/matchingeventpb"

	"google.golang.org/protobuf/proto"
)

func DriverAssignmentDTOFromPB(input *matchingeventpb.DriverAssignmentEvent) eventdto.DriverAssignmentDTO {
	if input == nil {
		return eventdto.DriverAssignmentDTO{}
	}

	pickupAddress := ""
	dropoffAddress := ""
	pickupLat := 0.0
	pickupLng := 0.0
	dropoffLat := 0.0
	dropoffLng := 0.0
	if input.GetPickupLocation() != nil {
		pickupLat = input.GetPickupLocation().GetLat()
		pickupLng = input.GetPickupLocation().GetLng()
		pickupAddress = input.GetPickupLocation().GetAddress()
	}
	if input.GetDropoffLocation() != nil {
		dropoffLat = input.GetDropoffLocation().GetLat()
		dropoffLng = input.GetDropoffLocation().GetLng()
		dropoffAddress = input.GetDropoffLocation().GetAddress()
	}

	return eventdto.DriverAssignmentDTO{
		RouteID:        input.GetRouteId(),
		DriverID:       input.GetDriverId(),
		UserID:         input.GetUserId(),
		Status:         input.GetStatus(),
		Price:          input.GetPrice(),
		PickupLat:      pickupLat,
		PickupLng:      pickupLng,
		PickupAddress:  pickupAddress,
		DropoffLat:     dropoffLat,
		DropoffLng:     dropoffLng,
		DropoffAddress: dropoffAddress,
		TimestampUnix:  input.GetTimestamp(),
	}
}

func DriverDecisionDTOFromPB(input *matchingeventpb.DriverDecisionEvent) eventdto.DriverDecisionDTO {
	if input == nil {
		return eventdto.DriverDecisionDTO{}
	}
	return eventdto.DriverDecisionDTO{
		RouteID:       input.GetRouteId(),
		DriverID:      input.GetDriverId(),
		Action:        strings.ToLower(strings.TrimPrefix(input.GetAction().String(), "DRIVER_DECISION_ACTION_")),
		Reason:        input.GetReason(),
		TimestampUnix: input.GetTimestamp(),
	}
}

func DriverDecisionDTOFromLegacyJSON(input LegacyDriverActionPayload) eventdto.DriverDecisionDTO {
	return eventdto.DriverDecisionDTO{
		RouteID:       input.RouteID,
		DriverID:      input.DriverID,
		Action:        strings.ToLower(strings.TrimSpace(input.Action)),
		TimestampUnix: input.Timestamp,
	}
}

func PassengerCancelDTOFromPB(input *drivercancelpb.PassengerCancelRequest) eventdto.PassengerCancelDTO {
	if input == nil {
		return eventdto.PassengerCancelDTO{}
	}
	return eventdto.PassengerCancelDTO{
		OrderID:       input.GetOrderId(),
		UserID:        input.GetUserId(),
		Reason:        input.GetReason(),
		TimestampUnix: input.GetTimestamp(),
	}
}

func DriverDecisionPBFromModel(input model.DriverDecision) *matchingeventpb.DriverDecisionEvent {
	action := matchingeventpb.DriverDecisionAction_DRIVER_DECISION_ACTION_UNSPECIFIED
	switch strings.ToLower(strings.TrimSpace(input.Action)) {
	case "accept", "accepted":
		action = matchingeventpb.DriverDecisionAction_DRIVER_DECISION_ACTION_ACCEPT
	case "reject", "rejected", "decline", "declined":
		action = matchingeventpb.DriverDecisionAction_DRIVER_DECISION_ACTION_REJECT
	case "cancel", "cancelled", "canceled":
		action = matchingeventpb.DriverDecisionAction_DRIVER_DECISION_ACTION_CANCEL
	}

	ts := input.TimestampUnix
	if ts == 0 {
		ts = time.Now().Unix()
	}
	return &matchingeventpb.DriverDecisionEvent{
		RouteId:   input.RouteID,
		DriverId:  input.DriverID,
		Action:    action,
		Timestamp: ts,
		Reason:    input.Reason,
	}
}

func DriverCancelResponsePBFromModel(input model.DriverCancelResult) *drivercancelpb.DriverCancelResponse {
	ts := input.TimestampUnix
	if ts == 0 {
		ts = time.Now().Unix()
	}
	return &drivercancelpb.DriverCancelResponse{
		OrderId:   input.OrderID,
		DriverId:  input.DriverID,
		Status:    input.Status,
		Timestamp: ts,
	}
}

func MustMarshalProto(msg proto.Message) ([]byte, error) {
	return proto.Marshal(msg)
}

type LegacyDriverActionPayload struct {
	RouteID   string `json:"route_id"`
	DriverID  string `json:"driver_id"`
	Action    string `json:"action"`
	Timestamp int64  `json:"timestamp"`
}

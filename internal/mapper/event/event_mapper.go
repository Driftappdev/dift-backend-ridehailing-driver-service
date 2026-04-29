package eventmapper

import (
	"time"

	eventdto "dift_backend_go/driver-service/internal/dto/event"
	"dift_backend_go/driver-service/internal/model"
)

func LocationModelFromDTO(input eventdto.LocationUpdateDTO) model.LocationUpdate {
	return model.LocationUpdate{
		DriverID:      input.DriverID,
		Latitude:      input.Latitude,
		Longitude:     input.Longitude,
		TimestampUnix: input.TimestampUnix,
	}
}

func AssignmentModelFromDTO(input eventdto.DriverAssignmentDTO) model.DriverAssignment {
	return model.DriverAssignment{
		RouteID:        input.RouteID,
		DriverID:       input.DriverID,
		UserID:         input.UserID,
		Status:         input.Status,
		Price:          input.Price,
		PickupLat:      input.PickupLat,
		PickupLng:      input.PickupLng,
		PickupAddress:  input.PickupAddress,
		DropoffLat:     input.DropoffLat,
		DropoffLng:     input.DropoffLng,
		DropoffAddress: input.DropoffAddress,
		TimestampUnix:  input.TimestampUnix,
	}
}

func DecisionModelFromDTO(input eventdto.DriverDecisionDTO) model.DriverDecision {
	return model.DriverDecision{
		RouteID:       input.RouteID,
		DriverID:      input.DriverID,
		Action:        input.Action,
		Reason:        input.Reason,
		TimestampUnix: input.TimestampUnix,
	}
}

func PassengerCancelModelFromDTO(input eventdto.PassengerCancelDTO) model.PassengerCancel {
	return model.PassengerCancel{
		OrderID:       input.OrderID,
		UserID:        input.UserID,
		Reason:        input.Reason,
		TimestampUnix: input.TimestampUnix,
	}
}

func LocationDTOFromModel(input model.LocationUpdate) eventdto.LocationUpdateDTO {
	return eventdto.LocationUpdateDTO{
		DriverID:      input.DriverID,
		Latitude:      input.Latitude,
		Longitude:     input.Longitude,
		TimestampUnix: input.TimestampUnix,
	}
}

func EnsureTimestampUnix(ts int64) int64 {
	if ts > 0 {
		return ts
	}
	return time.Now().Unix()
}

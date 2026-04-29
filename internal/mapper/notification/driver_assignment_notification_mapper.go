package notificationmapper

import (
	"strings"

	notificationdto "dift_backend_go/driver-service/internal/dto/notification"
	"dift_backend_go/driver-service/internal/model"
)

func DriverAssignmentNotificationDTOFromModel(input model.DriverAssignmentNotice) notificationdto.DriverAssignmentNotificationDTO {
	driverName := strings.TrimSpace(input.DriverID)
	return notificationdto.DriverAssignmentNotificationDTO{
		RouteID:        input.RouteID,
		UserID:         input.UserID,
		DriverID:       input.DriverID,
		DriverName:     driverName,
		Status:         input.Status,
		PickupLat:      input.PickupLat,
		PickupLng:      input.PickupLng,
		PickupAddress:  input.PickupAddress,
		DropoffLat:     input.DropoffLat,
		DropoffLng:     input.DropoffLng,
		DropoffAddress: input.DropoffAddress,
		Price:          input.Price,
		TimestampUnix:  input.TimestampUnix,
	}
}

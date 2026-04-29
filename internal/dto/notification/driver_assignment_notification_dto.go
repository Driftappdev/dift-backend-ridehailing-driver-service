package notificationdto

type DriverAssignmentNotificationDTO struct {
	RouteID        string
	UserID         string
	DriverID       string
	DriverName     string
	Status         string
	PickupLat      float64
	PickupLng      float64
	PickupAddress  string
	DropoffLat     float64
	DropoffLng     float64
	DropoffAddress string
	Price          float64
	TimestampUnix  int64
}

package eventdto

type LocationUpdateDTO struct {
	DriverID      string
	Latitude      float64
	Longitude     float64
	TimestampUnix int64
}

type DriverAssignmentDTO struct {
	RouteID        string
	DriverID       string
	UserID         string
	Status         string
	Price          float64
	PickupLat      float64
	PickupLng      float64
	PickupAddress  string
	DropoffLat     float64
	DropoffLng     float64
	DropoffAddress string
	TimestampUnix  int64
}

type DriverDecisionDTO struct {
	RouteID       string
	DriverID      string
	Action        string
	Reason        string
	TimestampUnix int64
}

type PassengerCancelDTO struct {
	OrderID       string
	UserID        string
	Reason        string
	TimestampUnix int64
}

package model

type LocationUpdate struct {
	DriverID      string
	Latitude      float64
	Longitude     float64
	TimestampUnix int64
}

type DriverAssignment struct {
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

type DriverAssignmentNotice struct {
	RouteID                 string
	UserID                  string
	DriverID                string
	Status                  string
	Price                   float64
	PickupLat               float64
	PickupLng               float64
	PickupAddress           string
	DropoffLat              float64
	DropoffLng              float64
	DropoffAddress          string
	DistanceDriverToPickup  float64
	DistancePickupToDropoff float64
	DurationTotalSec        int32
	TimestampUnix           int64
}

type DriverDecision struct {
	RouteID       string
	DriverID      string
	Action        string
	Reason        string
	TimestampUnix int64
}

type PassengerCancel struct {
	OrderID       string
	UserID        string
	Reason        string
	TimestampUnix int64
}

type DriverCancelResult struct {
	OrderID       string
	DriverID      string
	Status        string
	TimestampUnix int64
}

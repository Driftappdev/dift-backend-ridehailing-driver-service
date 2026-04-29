package dto

import "time"

// LocationUpdate คือ struct ที่ใช้ภายใน Service
type LocationUpdate struct {
	DriverID  string
	Latitude  float64
	Longitude float64
	Timestamp time.Time
}

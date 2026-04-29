package utils

import "time"

// GetCurrentTime (ตัวอย่าง utility function)
func GetCurrentTime() time.Time {
	return time.Now().UTC()
}

package pbmapper

import (
	"time"

	eventdto "dift_backend_go/driver-service/internal/dto/event"
	"dift_backend_go/driver-service/internal/pb"
)

func LocationUpdateDTOFromPB(req *pb.LocationUpdate) eventdto.LocationUpdateDTO {
	if req == nil {
		return eventdto.LocationUpdateDTO{}
	}

	ts := time.Now().UTC()
	if req.Timestamp != nil && req.Timestamp.IsValid() {
		ts = req.Timestamp.AsTime().UTC()
	}

	return eventdto.LocationUpdateDTO{
		DriverID:      req.GetDriverId(),
		Latitude:      req.GetLatitude(),
		Longitude:     req.GetLongitude(),
		TimestampUnix: ts.Unix(),
	}
}

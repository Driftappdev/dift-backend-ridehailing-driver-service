package service

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	engine "dift_backend_go/driver-service/internal/engine"
	postgresadapter "dift_backend_go/driver-service/internal/engine/adapter/postgres"
	geo "dift_backend_go/driver-service/internal/integration/redis"
	directionsport "dift_backend_go/driver-service/internal/interface/directions"
	eventproducerport "dift_backend_go/driver-service/internal/interface/event_producer"
	notificationport "dift_backend_go/driver-service/internal/interface/notification"
	driverport "dift_backend_go/driver-service/internal/interface/service/driver"
	"dift_backend_go/driver-service/internal/model"

	"log/slog"
)

type driverServiceImpl struct {
	logger       *slog.Logger
	geoRepo      geo.GeoRepository
	producer     eventproducerport.EventProducerPort
	driverStatus DriverStatusService
	engine       *engine.DriverEngine
	store        *postgresadapter.Store
	routeClient  directionsport.RouteClientPort
	notifier     notificationport.DriverAssignmentNotifier
}

type DriverServiceOption func(*driverServiceImpl)

func WithEngine(e *engine.DriverEngine, store *postgresadapter.Store) DriverServiceOption {
	return func(s *driverServiceImpl) {
		s.engine = e
		s.store = store
	}
}

func WithRouteClient(client directionsport.RouteClientPort) DriverServiceOption {
	return func(s *driverServiceImpl) {
		s.routeClient = client
	}
}

func WithDriverAssignmentNotifier(notifier notificationport.DriverAssignmentNotifier) DriverServiceOption {
	return func(s *driverServiceImpl) {
		s.notifier = notifier
	}
}

var _ driverport.DriverServicePort = (*driverServiceImpl)(nil)

func NewDriverService(
	logger *slog.Logger,
	geoRepo geo.GeoRepository,
	producer eventproducerport.EventProducerPort,
	driverStatus DriverStatusService,
	opts ...DriverServiceOption,
) driverport.DriverServicePort {
	svc := &driverServiceImpl{
		logger:       logger,
		geoRepo:      geoRepo,
		producer:     producer,
		driverStatus: driverStatus,
	}
	for _, opt := range opts {
		opt(svc)
	}
	return svc
}

func (s *driverServiceImpl) ProcessMatchingAssignment(ctx context.Context, input model.DriverAssignment) error {
	if input.DriverID == "" {
		return errors.New("driver_id not found in assignment event")
	}
	input.TimestampUnix = normalizeTimestamp(input.TimestampUnix)
	logCtx := s.logger.With("route_id", input.RouteID, "driver_id", input.DriverID)
	logCtx.Info(
		"driver assignment received",
		"status", input.Status,
		"pickup_lat", input.PickupLat,
		"pickup_lng", input.PickupLng,
		"pickup_address", input.PickupAddress,
		"dropoff_lat", input.DropoffLat,
		"dropoff_lng", input.DropoffLng,
		"dropoff_address", input.DropoffAddress,
	)

	notice := model.DriverAssignmentNotice{
		RouteID:                 input.RouteID,
		UserID:                  input.UserID,
		DriverID:                input.DriverID,
		Status:                  firstNonEmpty(input.Status, "success"),
		Price:                   input.Price,
		PickupLat:               input.PickupLat,
		PickupLng:               input.PickupLng,
		PickupAddress:           input.PickupAddress,
		DropoffLat:              input.DropoffLat,
		DropoffLng:              input.DropoffLng,
		DropoffAddress:          input.DropoffAddress,
		DistancePickupToDropoff: straightLineDistanceKm(input.PickupLat, input.PickupLng, input.DropoffLat, input.DropoffLng),
		TimestampUnix:           input.TimestampUnix,
	}

	if s.engine != nil && s.store != nil {
		now := time.Now().UTC()
		db := s.store.DB()
		if err := postgresadapter.BootstrapDriverIfMissing(ctx, db, input.DriverID); err != nil {
			return fmt.Errorf("bootstrap driver: %w", err)
		}
		job := &engine.Job{
			ID:             input.RouteID,
			OrderID:        input.RouteID,
			PassengerID:    input.UserID,
			PickupLocation: engine.Location{Lat: input.PickupLat, Lng: input.PickupLng},
			DropLocation:   engine.Location{Lat: input.DropoffLat, Lng: input.DropoffLng},
			OfferedAt:      now,
			ExpiresAt:      now.Add(30 * time.Second),
			EstimatedFare:  input.Price,
		}
		if err := postgresadapter.UpsertOfferedJob(ctx, db, job); err != nil {
			return fmt.Errorf("upsert offered job: %w", err)
		}
		idempotency := fmt.Sprintf("offer:%s:%s:%d", input.DriverID, input.RouteID, input.TimestampUnix)
		if err := s.engine.UpdateStatus(ctx, engine.UpdateStatusCmd{
			IdempotencyKey: idempotency,
			DriverID:       input.DriverID,
			TargetStatus:   engine.DriverStatusOffered,
			JobID:          &input.RouteID,
		}); err != nil && !errors.Is(err, engine.ErrIdempotencyConflict) {
			return err
		}
	}

	if lat, lng, _, err := s.geoRepo.GetDriverLocation(ctx, input.DriverID); err == nil {
		notice.DistanceDriverToPickup = straightLineDistanceKm(lat, lng, input.PickupLat, input.PickupLng)
		if s.routeClient != nil {
			distanceKm, durationSec, _, routeErr := s.routeClient.CalculateDriverToPickup(ctx, model.LocationUpdate{
				DriverID:  input.DriverID,
				Latitude:  lat,
				Longitude: lng,
			}, input)
			if routeErr != nil {
				logCtx.Warn("failed to calculate driver to pickup route", "error", routeErr)
			} else {
				notice.DistanceDriverToPickup = distanceKm
				notice.DurationTotalSec = durationSec
			}
		}
	} else {
		logCtx.Warn("driver current location unavailable", "error", err)
	}

	if s.notifier != nil {
		if err := s.notifier.NotifyDriverAssignment(ctx, notice); err != nil {
			logCtx.Error("failed to publish driver assignment notification", "error", err)
		}
	}

	if s.producer == nil {
		return nil
	}
	return s.producer.PublishAssignmentNotice(ctx, notice)
}

func (s *driverServiceImpl) ProcessDriverDecision(ctx context.Context, input model.DriverDecision) error {
	if input.RouteID == "" || input.DriverID == "" {
		return nil
	}
	action := strings.ToLower(strings.TrimSpace(input.Action))
	input.Action = action
	input.TimestampUnix = normalizeTimestamp(input.TimestampUnix)

	if s.engine != nil {
		idempotency := fmt.Sprintf("decision:%s:%s:%s:%d", input.DriverID, input.RouteID, action, input.TimestampUnix)
		switch action {
		case "cancel", "cancelled", "canceled", "decline", "declined":
			if err := s.engine.DeclineJob(ctx, engine.DeclineJobCmd{
				IdempotencyKey: idempotency,
				DriverID:       input.DriverID,
				JobID:          input.RouteID,
				Reason:         input.Reason,
			}); err != nil && !errors.Is(err, engine.ErrIdempotencyConflict) {
				return err
			}
		case "accept", "accepted":
			if _, err := s.engine.AcceptJob(ctx, engine.AcceptJobCmd{
				IdempotencyKey: idempotency,
				DriverID:       input.DriverID,
				JobID:          input.RouteID,
				AcceptedAt:     time.Unix(input.TimestampUnix, 0).UTC(),
			}); err != nil && !errors.Is(err, engine.ErrIdempotencyConflict) {
				return err
			}
		}
	}

	if action == "cancel" || action == "cancelled" || action == "canceled" {
		return s.publishOrderCancelled(ctx, model.DriverCancelResult{
			OrderID:       input.RouteID,
			DriverID:      input.DriverID,
			Status:        "cancelled",
			TimestampUnix: input.TimestampUnix,
		})
	}

	if s.producer == nil {
		return nil
	}
	return s.producer.PublishOrderDecision(ctx, input)
}

func (s *driverServiceImpl) ProcessPassengerCancel(ctx context.Context, input model.PassengerCancel) error {
	_ = ctx
	if input.OrderID == "" {
		return nil
	}
	return nil
}

func (s *driverServiceImpl) publishOrderCancelled(ctx context.Context, input model.DriverCancelResult) error {
	if s.producer == nil {
		return nil
	}
	if input.Status == "" {
		input.Status = "cancelled"
	}
	input.TimestampUnix = normalizeTimestamp(input.TimestampUnix)
	return s.producer.PublishOrderCancelled(ctx, input)
}

func (s *driverServiceImpl) SetDriverOnline(ctx context.Context, driverID string, online bool) error {
	s.driverStatus.SetOnline(driverID, online)
	if s.engine != nil {
		status := engine.DriverStatusOffline
		if online {
			status = engine.DriverStatusOnline
		}
		if err := s.engine.UpdateStatus(ctx, engine.UpdateStatusCmd{
			IdempotencyKey: fmt.Sprintf("driver_online:%s:%t:%d", driverID, online, time.Now().UnixNano()),
			DriverID:       driverID,
			TargetStatus:   status,
		}); err != nil && !errors.Is(err, engine.ErrIdempotencyConflict) {
			return err
		}
	}
	return nil
}

func (s *driverServiceImpl) IsDriverOnline(driverID string) bool {
	return s.driverStatus.IsOnline(driverID)
}

func (s *driverServiceImpl) GetAllOnlineDrivers() []string {
	return s.driverStatus.GetAllOnlineDrivers()
}

func normalizeTimestamp(ts int64) int64 {
	if ts > 0 {
		return ts
	}
	return time.Now().Unix()
}

func validateCoordinates(lat, lng float64) error {
	if lat < -90 || lat > 90 || lng < -180 || lng > 180 {
		return fmt.Errorf("invalid coordinates: lat=%f, lng=%f", lat, lng)
	}
	return nil
}

func straightLineDistanceKm(lat1, lng1, lat2, lng2 float64) float64 {
	const earthRadiusKm = 6371.0
	lat1Rad := lat1 * math.Pi / 180
	lat2Rad := lat2 * math.Pi / 180
	dLat := (lat2 - lat1) * math.Pi / 180
	dLng := (lng2 - lng1) * math.Pi / 180

	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1Rad)*math.Cos(lat2Rad)*math.Sin(dLng/2)*math.Sin(dLng/2)
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))

	return earthRadiusKm * c
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

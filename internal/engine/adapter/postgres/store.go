package postgresadapter

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	engine "dift_backend_go/driver-service/internal/engine"
)

type Store struct {
	db *sql.DB
}

func NewStore(db *sql.DB) *Store {
	return &Store{db: db}
}

func (s *Store) DB() *sql.DB {
	return s.db
}

func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *Store) Execute(ctx context.Context, fn func(ctx context.Context, uow engine.UnitOfWorkContext) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	uow := &uowContext{tx: tx}
	if err := fn(ctx, uow); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

type uowContext struct {
	tx *sql.Tx
}

func (u *uowContext) Drivers() engine.DriverRepository { return &driverRepo{tx: u.tx} }
func (u *uowContext) Jobs() engine.JobRepository       { return &jobRepo{tx: u.tx} }
func (u *uowContext) Outbox() engine.OutboxRepository  { return &outboxRepo{tx: u.tx} }

type driverRepo struct {
	tx *sql.Tx
}

func (r *driverRepo) FindByID(ctx context.Context, driverID string) (*engine.Driver, error) {
	const q = `
	SELECT id, status, current_job_id, version, last_updated_at, name, vehicle_id, phone_number, rating, total_trips
	FROM drivers
	WHERE id = $1`

	var d engine.Driver
	var currentJobID sql.NullString
	if err := r.tx.QueryRowContext(ctx, q, driverID).Scan(
		&d.ID,
		&d.Status,
		&currentJobID,
		&d.Version,
		&d.LastUpdatedAt,
		&d.Metadata.Name,
		&d.Metadata.VehicleID,
		&d.Metadata.PhoneNumber,
		&d.Metadata.Rating,
		&d.Metadata.TotalTrips,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, engine.ErrDriverNotFound
		}
		return nil, err
	}
	if currentJobID.Valid {
		d.CurrentJobID = &currentJobID.String
	}
	return &d, nil
}

func (r *driverRepo) Save(ctx context.Context, driver *engine.Driver) error {
	const q = `
	UPDATE drivers
	SET status = $1,
	    current_job_id = $2,
	    version = $3,
	    last_updated_at = $4,
	    name = $5,
	    vehicle_id = $6,
	    phone_number = $7,
	    rating = $8,
	    total_trips = $9
	WHERE id = $10 AND version = $11`

	var currentJobID any
	if driver.CurrentJobID != nil {
		currentJobID = *driver.CurrentJobID
	}
	res, err := r.tx.ExecContext(ctx, q,
		driver.Status,
		currentJobID,
		driver.Version,
		driver.LastUpdatedAt,
		driver.Metadata.Name,
		driver.Metadata.VehicleID,
		driver.Metadata.PhoneNumber,
		driver.Metadata.Rating,
		driver.Metadata.TotalTrips,
		driver.ID,
		driver.Version-1,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return engine.ErrStaleVersion
	}
	return nil
}

type jobRepo struct {
	tx *sql.Tx
}

func (r *jobRepo) FindByID(ctx context.Context, jobID string) (*engine.Job, error) {
	const q = `
	SELECT id, order_id, passenger_id, driver_id, pickup_lat, pickup_lng, drop_lat, drop_lng,
	       offered_at, accepted_at, expires_at, estimated_fare
	FROM driver_jobs
	WHERE id = $1`

	var j engine.Job
	var driverID sql.NullString
	var acceptedAt sql.NullTime
	if err := r.tx.QueryRowContext(ctx, q, jobID).Scan(
		&j.ID,
		&j.OrderID,
		&j.PassengerID,
		&driverID,
		&j.PickupLocation.Lat,
		&j.PickupLocation.Lng,
		&j.DropLocation.Lat,
		&j.DropLocation.Lng,
		&j.OfferedAt,
		&acceptedAt,
		&j.ExpiresAt,
		&j.EstimatedFare,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, engine.ErrJobNotFound
		}
		return nil, err
	}
	if driverID.Valid {
		j.DriverID = &driverID.String
	}
	if acceptedAt.Valid {
		t := acceptedAt.Time
		j.AcceptedAt = &t
	}
	return &j, nil
}

func (r *jobRepo) ClaimJob(ctx context.Context, jobID, driverID string) error {
	const q = `UPDATE driver_jobs SET driver_id = $1 WHERE id = $2 AND driver_id IS NULL`
	res, err := r.tx.ExecContext(ctx, q, driverID, jobID)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return engine.ErrJobAlreadyAccepted
	}
	return nil
}

func (r *jobRepo) Save(ctx context.Context, job *engine.Job) error {
	const q = `
	UPDATE driver_jobs
	SET order_id = $1,
	    passenger_id = $2,
	    driver_id = $3,
	    pickup_lat = $4,
	    pickup_lng = $5,
	    drop_lat = $6,
	    drop_lng = $7,
	    offered_at = $8,
	    accepted_at = $9,
	    expires_at = $10,
	    estimated_fare = $11
	WHERE id = $12`

	var driverID any
	if job.DriverID != nil {
		driverID = *job.DriverID
	}
	var acceptedAt any
	if job.AcceptedAt != nil {
		acceptedAt = *job.AcceptedAt
	}
	_, err := r.tx.ExecContext(ctx, q,
		job.OrderID,
		job.PassengerID,
		driverID,
		job.PickupLocation.Lat,
		job.PickupLocation.Lng,
		job.DropLocation.Lat,
		job.DropLocation.Lng,
		job.OfferedAt,
		acceptedAt,
		job.ExpiresAt,
		job.EstimatedFare,
		job.ID,
	)
	return err
}

type outboxRepo struct {
	tx *sql.Tx
}

func (r *outboxRepo) AppendEvents(ctx context.Context, events []*engine.OutboxEvent) error {
	const q = `
	INSERT INTO driver_outbox_events
	(id, aggregate_id, aggregate_type, event_type, payload, headers, idempotency_key, created_at, retry_count)
	VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb, $7, $8, $9)`

	for _, e := range events {
		payload, err := json.Marshal(e.Payload)
		if err != nil {
			return fmt.Errorf("marshal outbox payload: %w", err)
		}
		headers, err := json.Marshal(e.Headers)
		if err != nil {
			return fmt.Errorf("marshal outbox headers: %w", err)
		}
		if _, err := r.tx.ExecContext(ctx, q,
			e.ID,
			e.AggregateID,
			e.AggregateType,
			string(e.EventType),
			string(payload),
			string(headers),
			e.IdempotencyKey,
			e.CreatedAt,
			e.RetryCount,
		); err != nil {
			return err
		}
	}
	return nil
}

func BootstrapDriverIfMissing(ctx context.Context, db *sql.DB, driverID string) error {
	const q = `
	INSERT INTO drivers (id, status, version, last_updated_at, name, vehicle_id, phone_number, rating, total_trips)
	VALUES ($1, $2, 1, $3, '', '', '', 5.0, 0)
	ON CONFLICT (id) DO NOTHING`
	_, err := db.ExecContext(ctx, q, driverID, engine.DriverStatusOnline, time.Now().UTC())
	return err
}

func UpsertOfferedJob(ctx context.Context, db *sql.DB, job *engine.Job) error {
	const q = `
	INSERT INTO driver_jobs
	(id, order_id, passenger_id, driver_id, pickup_lat, pickup_lng, drop_lat, drop_lng, offered_at, expires_at, estimated_fare)
	VALUES ($1,$2,$3,NULL,$4,$5,$6,$7,$8,$9,$10)
	ON CONFLICT (id) DO UPDATE SET
	order_id = EXCLUDED.order_id,
	passenger_id = EXCLUDED.passenger_id,
	pickup_lat = EXCLUDED.pickup_lat,
	pickup_lng = EXCLUDED.pickup_lng,
	drop_lat = EXCLUDED.drop_lat,
	drop_lng = EXCLUDED.drop_lng,
	offered_at = EXCLUDED.offered_at,
	expires_at = EXCLUDED.expires_at,
	estimated_fare = EXCLUDED.estimated_fare`
	_, err := db.ExecContext(ctx, q,
		job.ID,
		job.OrderID,
		job.PassengerID,
		job.PickupLocation.Lat,
		job.PickupLocation.Lng,
		job.DropLocation.Lat,
		job.DropLocation.Lng,
		job.OfferedAt,
		job.ExpiresAt,
		job.EstimatedFare,
	)
	return err
}

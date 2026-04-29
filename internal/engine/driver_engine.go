// Package engine provides the core business logic for the Driver Service.
// Architecture: Event-Driven + FSM + Outbox Pattern + Idempotency + Circuit Breaker
package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
)

// ─────────────────────────────────────────────────────────────────────────────
// DOMAIN ERRORS
// ─────────────────────────────────────────────────────────────────────────────

var (
	ErrInvalidTransition   = errors.New("engine: invalid state transition")
	ErrDriverNotFound      = errors.New("engine: driver not found")
	ErrJobNotFound         = errors.New("engine: job not found")
	ErrIdempotencyConflict = errors.New("engine: duplicate idempotency key")
	ErrLockAcquireFailed   = errors.New("engine: failed to acquire distributed lock")
	ErrCircuitOpen         = errors.New("engine: circuit breaker is open")
	ErrStaleVersion        = errors.New("engine: optimistic locking version mismatch")
	ErrJobAlreadyAccepted  = errors.New("engine: job already accepted by another driver")
	ErrInvalidDriverStatus = errors.New("engine: driver status does not allow this action")
)

// ─────────────────────────────────────────────────────────────────────────────
// DOMAIN TYPES — Driver FSM States
// ─────────────────────────────────────────────────────────────────────────────

// DriverStatus represents the finite states of a driver in the system.
// Transitions are strictly validated — no arbitrary hops allowed.
type DriverStatus string

const (
	DriverStatusOffline    DriverStatus = "OFFLINE"     // Not available, app closed
	DriverStatusOnline     DriverStatus = "ONLINE"      // Available to receive jobs
	DriverStatusOffered    DriverStatus = "OFFERED"     // Received a job notification, pending acceptance
	DriverStatusAccepted   DriverStatus = "ACCEPTED"    // Accepted the job, en route to pickup
	DriverStatusArrivedAt  DriverStatus = "ARRIVED_AT"  // At pickup location, waiting for passenger
	DriverStatusInProgress DriverStatus = "IN_PROGRESS" // Passenger onboard, trip underway
	DriverStatusCompleted  DriverStatus = "COMPLETED"   // Trip finished, settling
	DriverStatusCancelled  DriverStatus = "CANCELLED"   // Trip cancelled (driver or system)
	DriverStatusSuspended  DriverStatus = "SUSPENDED"   // Suspended by compliance/risk system
)

// validTransitions is the canonical FSM transition table.
// Any transition NOT in this map is forbidden by the engine.
var validTransitions = map[DriverStatus][]DriverStatus{
	DriverStatusOffline:    {DriverStatusOnline},
	DriverStatusOnline:     {DriverStatusOffered, DriverStatusOffline},
	DriverStatusOffered:    {DriverStatusAccepted, DriverStatusOnline, DriverStatusCancelled},
	DriverStatusAccepted:   {DriverStatusArrivedAt, DriverStatusCancelled},
	DriverStatusArrivedAt:  {DriverStatusInProgress, DriverStatusCancelled},
	DriverStatusInProgress: {DriverStatusCompleted, DriverStatusCancelled},
	DriverStatusCompleted:  {DriverStatusOnline},
	DriverStatusCancelled:  {DriverStatusOnline},
	DriverStatusSuspended:  {}, // Terminal — only admin can lift via out-of-band flow
}

// canTransition checks whether FSM allows moving from src → dst.
func canTransition(src, dst DriverStatus) bool {
	allowed, ok := validTransitions[src]
	if !ok {
		return false
	}
	for _, s := range allowed {
		if s == dst {
			return true
		}
	}
	return false
}

// ─────────────────────────────────────────────────────────────────────────────
// DOMAIN TYPES — Core Entities
// ─────────────────────────────────────────────────────────────────────────────

// Driver is the aggregate root for a driver's lifecycle.
type Driver struct {
	ID            string       `json:"id"`
	Status        DriverStatus `json:"status"`
	CurrentJobID  *string      `json:"current_job_id,omitempty"`
	Version       int64        `json:"version"` // Optimistic locking
	LastUpdatedAt time.Time    `json:"last_updated_at"`
	Metadata      DriverMeta   `json:"metadata"`
}

// DriverMeta holds non-behavioral driver attributes.
type DriverMeta struct {
	Name        string  `json:"name"`
	VehicleID   string  `json:"vehicle_id"`
	PhoneNumber string  `json:"phone_number"`
	Rating      float64 `json:"rating"`
	TotalTrips  int64   `json:"total_trips"`
}

// Job represents a ride-hailing job assigned to a driver.
type Job struct {
	ID             string     `json:"id"`
	OrderID        string     `json:"order_id"`
	PassengerID    string     `json:"passenger_id"`
	DriverID       *string    `json:"driver_id,omitempty"`
	PickupLocation Location   `json:"pickup_location"`
	DropLocation   Location   `json:"drop_location"`
	OfferedAt      time.Time  `json:"offered_at"`
	AcceptedAt     *time.Time `json:"accepted_at,omitempty"`
	ExpiresAt      time.Time  `json:"expires_at"` // Auto-decline after TTL
	EstimatedFare  float64    `json:"estimated_fare"`
}

// Location is a geographic coordinate pair.
type Location struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

// ─────────────────────────────────────────────────────────────────────────────
// DOMAIN EVENTS — Outbox Entries
// ─────────────────────────────────────────────────────────────────────────────

// EventType is a typed string for domain events.
type EventType string

const (
	EventDriverJobAccepted  EventType = "driver.job.accepted"
	EventDriverJobDeclined  EventType = "driver.job.declined"
	EventDriverJobCompleted EventType = "driver.job.completed"
	EventDriverJobCancelled EventType = "driver.job.cancelled"
	EventDriverWentOnline   EventType = "driver.went_online"
	EventDriverWentOffline  EventType = "driver.went_offline"
	EventDriverArrived      EventType = "driver.arrived_at_pickup"
	EventDriverTripStarted  EventType = "driver.trip.started"
)

// OutboxEvent is a domain event staged for reliable async dispatch.
// Uses the Transactional Outbox Pattern — events are committed atomically
// with the state change, then a relay pushes them to the message broker.
type OutboxEvent struct {
	ID             string            `json:"id"`
	AggregateID    string            `json:"aggregate_id"`   // driver_id
	AggregateType  string            `json:"aggregate_type"` // "driver"
	EventType      EventType         `json:"event_type"`
	Payload        any               `json:"payload"`
	Headers        map[string]string `json:"headers"`
	IdempotencyKey string            `json:"idempotency_key"`
	CreatedAt      time.Time         `json:"created_at"`
	PublishedAt    *time.Time        `json:"published_at,omitempty"`
	RetryCount     int               `json:"retry_count"`
}

// JobAcceptedPayload is the event payload sent to order-service and matching-service.
type JobAcceptedPayload struct {
	JobID       string     `json:"job_id"`
	OrderID     string     `json:"order_id"`
	DriverID    string     `json:"driver_id"`
	PassengerID string     `json:"passenger_id"`
	AcceptedAt  time.Time  `json:"accepted_at"`
	DriverMeta  DriverMeta `json:"driver_meta"`
}

// JobDeclinedPayload carries decline context for matching-service re-routing.
type JobDeclinedPayload struct {
	JobID      string    `json:"job_id"`
	OrderID    string    `json:"order_id"`
	DriverID   string    `json:"driver_id"`
	DeclinedAt time.Time `json:"declined_at"`
	Reason     string    `json:"reason"`
	IsExpired  bool      `json:"is_expired"`
}

// StatusChangedPayload is a generic payload for other state transitions.
type StatusChangedPayload struct {
	DriverID   string       `json:"driver_id"`
	JobID      *string      `json:"job_id,omitempty"`
	OrderID    *string      `json:"order_id,omitempty"`
	FromStatus DriverStatus `json:"from_status"`
	ToStatus   DriverStatus `json:"to_status"`
	OccurredAt time.Time    `json:"occurred_at"`
}

// ─────────────────────────────────────────────────────────────────────────────
// PORTS (Interfaces) — Dependency Inversion for testability & pluggability
// ─────────────────────────────────────────────────────────────────────────────

// DriverRepository is the persistence port for Driver aggregate.
type DriverRepository interface {
	// FindByID retrieves a Driver. Returns ErrDriverNotFound if absent.
	FindByID(ctx context.Context, driverID string) (*Driver, error)

	// Save persists a Driver using optimistic locking.
	// Returns ErrStaleVersion on version conflict.
	Save(ctx context.Context, driver *Driver) error
}

// JobRepository is the persistence port for Job aggregate.
type JobRepository interface {
	FindByID(ctx context.Context, jobID string) (*Job, error)

	// ClaimJob atomically assigns the job to a driver.
	// Returns ErrJobAlreadyAccepted if another driver got there first.
	ClaimJob(ctx context.Context, jobID, driverID string) error

	Save(ctx context.Context, job *Job) error
}

// OutboxRepository stages domain events for the outbox relay.
type OutboxRepository interface {
	// AppendEvents appends events within the same transaction as the state change.
	AppendEvents(ctx context.Context, events []*OutboxEvent) error
}

// IdempotencyStore prevents duplicate command execution.
type IdempotencyStore interface {
	// SetIfAbsent returns true if the key was new (first execution).
	// Returns false if the key already existed (duplicate — skip execution).
	SetIfAbsent(ctx context.Context, key string, ttl time.Duration) (bool, error)
}

// DistributedLock prevents concurrent mutations on the same resource.
type DistributedLock interface {
	// Acquire attempts to lock the resource. Returns ErrLockAcquireFailed on timeout.
	Acquire(ctx context.Context, resource string, ttl time.Duration) (LockToken, error)

	// Release releases the held lock. Must always be deferred after Acquire.
	Release(ctx context.Context, token LockToken) error
}

// LockToken is an opaque token returned by DistributedLock.Acquire.
type LockToken interface {
	// Value returns the raw token string (used internally).
	Value() string
}

// UnitOfWork encapsulates atomic commit of driver, job, and outbox writes.
// Implementations wrap all three repositories in a single DB transaction.
type UnitOfWork interface {
	// Execute runs fn inside a transaction. Commits on nil error, rolls back otherwise.
	Execute(ctx context.Context, fn func(ctx context.Context, uow UnitOfWorkContext) error) error
}

// UnitOfWorkContext exposes transactional repositories within a UoW.
type UnitOfWorkContext interface {
	Drivers() DriverRepository
	Jobs() JobRepository
	Outbox() OutboxRepository
}

// Clock is an injectable time provider for testability.
type Clock interface {
	Now() time.Time
}

// realClock is the production Clock implementation.
type realClock struct{}

func (realClock) Now() time.Time { return time.Now().UTC() }

// ─────────────────────────────────────────────────────────────────────────────
// CIRCUIT BREAKER — Downstream protection
// ─────────────────────────────────────────────────────────────────────────────

// CircuitState represents the three states of a circuit breaker.
type CircuitState int

const (
	CircuitClosed   CircuitState = iota // Normal operation
	CircuitOpen                         // Failing — reject calls fast
	CircuitHalfOpen                     // Probe — allow one call through
)

// CircuitBreaker protects downstream calls with failure-rate thresholds.
type CircuitBreaker struct {
	mu           sync.Mutex
	state        CircuitState
	failures     int
	successes    int
	lastFailedAt time.Time
	threshold    int
	cooldown     time.Duration
	halfOpenMax  int
	clock        Clock
}

// NewCircuitBreaker creates a production-grade circuit breaker.
//   - threshold: consecutive failures before opening
//   - cooldown:  time to wait before attempting half-open
//   - halfOpenMax: successful probes needed to close again
func NewCircuitBreaker(threshold int, cooldown time.Duration, halfOpenMax int, clock Clock) *CircuitBreaker {
	return &CircuitBreaker{
		state:       CircuitClosed,
		threshold:   threshold,
		cooldown:    cooldown,
		halfOpenMax: halfOpenMax,
		clock:       clock,
	}
}

// Execute runs fn through the circuit breaker. Returns ErrCircuitOpen if open.
func (cb *CircuitBreaker) Execute(fn func() error) error {
	if err := cb.preCheck(); err != nil {
		return err
	}
	err := fn()
	cb.postRecord(err)
	return err
}

func (cb *CircuitBreaker) preCheck() error {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	switch cb.state {
	case CircuitOpen:
		if cb.clock.Now().Sub(cb.lastFailedAt) >= cb.cooldown {
			cb.state = CircuitHalfOpen
			cb.successes = 0
			return nil
		}
		return ErrCircuitOpen
	case CircuitHalfOpen:
		return nil
	default:
		return nil
	}
}

func (cb *CircuitBreaker) postRecord(err error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if err != nil {
		cb.failures++
		cb.lastFailedAt = cb.clock.Now()
		if cb.state == CircuitHalfOpen || cb.failures >= cb.threshold {
			cb.state = CircuitOpen
			cb.failures = 0
		}
		return
	}
	if cb.state == CircuitHalfOpen {
		cb.successes++
		if cb.successes >= cb.halfOpenMax {
			cb.state = CircuitClosed
			cb.failures = 0
		}
	} else {
		cb.failures = 0
	}
}

// State returns the current circuit state (for observability).
func (cb *CircuitBreaker) State() CircuitState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state
}

// ─────────────────────────────────────────────────────────────────────────────
// COMMAND STRUCTS — Input DTOs (validated before reaching engine)
// ─────────────────────────────────────────────────────────────────────────────

// AcceptJobCmd is the command issued when a driver taps "Accept" on their app.
type AcceptJobCmd struct {
	IdempotencyKey string // Client-generated UUID per tap; prevents double-accept
	DriverID       string
	JobID          string
	AcceptedAt     time.Time // Client timestamp (audited, not trusted for business logic)
}

func (c AcceptJobCmd) validate() error {
	if c.IdempotencyKey == "" {
		return fmt.Errorf("AcceptJobCmd: idempotency_key is required")
	}
	if c.DriverID == "" {
		return fmt.Errorf("AcceptJobCmd: driver_id is required")
	}
	if c.JobID == "" {
		return fmt.Errorf("AcceptJobCmd: job_id is required")
	}
	return nil
}

// DeclineJobCmd is issued when a driver dismisses or ignores a job (TTL expiry triggers auto-decline).
type DeclineJobCmd struct {
	IdempotencyKey string
	DriverID       string
	JobID          string
	Reason         string
	IsExpired      bool
}

func (c DeclineJobCmd) validate() error {
	if c.IdempotencyKey == "" {
		return fmt.Errorf("DeclineJobCmd: idempotency_key is required")
	}
	if c.DriverID == "" {
		return fmt.Errorf("DeclineJobCmd: driver_id is required")
	}
	if c.JobID == "" {
		return fmt.Errorf("DeclineJobCmd: job_id is required")
	}
	return nil
}

// UpdateStatusCmd is a generic status advancement command for other transitions.
type UpdateStatusCmd struct {
	IdempotencyKey string
	DriverID       string
	TargetStatus   DriverStatus
	JobID          *string
}

func (c UpdateStatusCmd) validate() error {
	if c.IdempotencyKey == "" {
		return fmt.Errorf("UpdateStatusCmd: idempotency_key is required")
	}
	if c.DriverID == "" {
		return fmt.Errorf("UpdateStatusCmd: driver_id is required")
	}
	if c.TargetStatus == "" {
		return fmt.Errorf("UpdateStatusCmd: target_status is required")
	}
	return nil
}

// ─────────────────────────────────────────────────────────────────────────────
// RESULT TYPES
// ─────────────────────────────────────────────────────────────────────────────

// AcceptJobResult is returned from a successful AcceptJob command.
type AcceptJobResult struct {
	DriverID   string
	JobID      string
	OrderID    string
	AcceptedAt time.Time
}

// ─────────────────────────────────────────────────────────────────────────────
// ENGINE — Core Domain Service
// ─────────────────────────────────────────────────────────────────────────────

const (
	lockTTL        = 10 * time.Second
	idempotencyTTL = 24 * time.Hour
	jobOfferTTL    = 30 * time.Second // Driver must accept within 30 seconds
)

// DriverEngine is the authoritative domain service for all driver-side business logic.
// It enforces:
//   - FSM state transitions
//   - Idempotency (exactly-once semantics per command)
//   - Distributed locking (prevents race conditions on the same driver/job)
//   - Transactional outbox (guaranteed event delivery to downstream services)
//   - Circuit breaker (downstream protection)
//   - Optimistic locking (detects stale reads)
type DriverEngine struct {
	uow      UnitOfWork
	idem     IdempotencyStore
	lock     DistributedLock
	clock    Clock
	cbOutbox *CircuitBreaker // Circuit breaker for outbox flush
}

// EngineConfig allows functional options for the engine.
type EngineConfig struct {
	Clock         Clock
	CBThreshold   int
	CBCooldown    time.Duration
	CBHalfOpenMax int
}

// defaultConfig provides sane production defaults.
func defaultConfig() EngineConfig {
	return EngineConfig{
		Clock:         realClock{},
		CBThreshold:   5,
		CBCooldown:    30 * time.Second,
		CBHalfOpenMax: 2,
	}
}

// EngineOption is a functional option for DriverEngine.
type EngineOption func(*EngineConfig)

// WithClock overrides the clock (use in tests to freeze time).
func WithClock(c Clock) EngineOption {
	return func(cfg *EngineConfig) { cfg.Clock = c }
}

// WithCircuitBreaker configures circuit breaker parameters.
func WithCircuitBreaker(threshold int, cooldown time.Duration, halfOpenMax int) EngineOption {
	return func(cfg *EngineConfig) {
		cfg.CBThreshold = threshold
		cfg.CBCooldown = cooldown
		cfg.CBHalfOpenMax = halfOpenMax
	}
}

// NewDriverEngine constructs the engine with all required dependencies.
func NewDriverEngine(
	uow UnitOfWork,
	idem IdempotencyStore,
	lock DistributedLock,
	opts ...EngineOption,
) *DriverEngine {
	cfg := defaultConfig()
	for _, o := range opts {
		o(&cfg)
	}
	return &DriverEngine{
		uow:      uow,
		idem:     idem,
		lock:     lock,
		clock:    cfg.Clock,
		cbOutbox: NewCircuitBreaker(cfg.CBThreshold, cfg.CBCooldown, cfg.CBHalfOpenMax, cfg.Clock),
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// COMMAND HANDLER: AcceptJob
//
// Flow:
//  1. Validate command
//  2. Idempotency check (skip if duplicate)
//  3. Acquire distributed lock on driver + job
//  4. Load driver aggregate
//  5. Load job aggregate
//  6. Validate job TTL (auto-decline if expired)
//  7. FSM transition: OFFERED → ACCEPTED
//  8. Claim job (atomic compare-and-set on job.driver_id)
//  9. Mutate driver aggregate
// 10. Stage outbox events: driver.job.accepted → order-service + matching-service
// 11. Commit via UoW (driver + job + outbox in one transaction)
// 12. Return result
// ─────────────────────────────────────────────────────────────────────────────

func (e *DriverEngine) AcceptJob(ctx context.Context, cmd AcceptJobCmd) (*AcceptJobResult, error) {
	// ── 1. Validate ──────────────────────────────────────────────────────────
	if err := cmd.validate(); err != nil {
		return nil, fmt.Errorf("validation: %w", err)
	}

	// ── 2. Idempotency ───────────────────────────────────────────────────────
	idemKey := e.buildIdempotencyKey("accept_job", cmd.IdempotencyKey)
	isNew, err := e.idem.SetIfAbsent(ctx, idemKey, idempotencyTTL)
	if err != nil {
		return nil, fmt.Errorf("idempotency check: %w", err)
	}
	if !isNew {
		// Duplicate request — safe to return a canonical conflict signal.
		// Callers should treat this as success (already processed).
		return nil, fmt.Errorf("%w: key=%s", ErrIdempotencyConflict, cmd.IdempotencyKey)
	}

	// ── 3. Distributed Lock (driver + job to prevent concurrent accept) ──────
	lockResource := e.buildLockResource("job_accept", cmd.DriverID, cmd.JobID)
	token, err := e.lock.Acquire(ctx, lockResource, lockTTL)
	if err != nil {
		return nil, fmt.Errorf("lock acquire: %w", err)
	}
	defer func() {
		_ = e.lock.Release(ctx, token) // Best-effort; lock TTL is the safety net
	}()

	var result *AcceptJobResult

	// ── 4–11. Transactional Unit of Work ────────────────────────────────────
	txErr := e.uow.Execute(ctx, func(txCtx context.Context, uow UnitOfWorkContext) error {
		// ── 4. Load Driver ────────────────────────────────────────────────────
		driver, err := uow.Drivers().FindByID(txCtx, cmd.DriverID)
		if err != nil {
			return fmt.Errorf("load driver: %w", err)
		}

		// ── 5. Load Job ───────────────────────────────────────────────────────
		job, err := uow.Jobs().FindByID(txCtx, cmd.JobID)
		if err != nil {
			return fmt.Errorf("load job: %w", err)
		}

		now := e.clock.Now()

		// ── 6. Job TTL guard ──────────────────────────────────────────────────
		if now.After(job.ExpiresAt) {
			// Job expired — auto-decline the driver, do NOT emit accept events
			return fmt.Errorf("job %s expired at %s: %w", job.ID, job.ExpiresAt, ErrInvalidDriverStatus)
		}

		// ── 7. FSM Transition guard ───────────────────────────────────────────
		if !canTransition(driver.Status, DriverStatusAccepted) {
			return fmt.Errorf(
				"driver %s: cannot transition %s → ACCEPTED: %w",
				driver.ID, driver.Status, ErrInvalidTransition,
			)
		}

		// ── 8. Atomic job claim (prevents two drivers accepting same job) ─────
		if err := uow.Jobs().ClaimJob(txCtx, job.ID, driver.ID); err != nil {
			return fmt.Errorf("claim job: %w", err)
		}

		// ── 9. Mutate Driver aggregate ────────────────────────────────────────
		prevStatus := driver.Status
		driver.Status = DriverStatusAccepted
		driver.CurrentJobID = &job.ID
		driver.Version++
		driver.LastUpdatedAt = now

		acceptedAt := now
		job.DriverID = &driver.ID
		job.AcceptedAt = &acceptedAt

		if err := uow.Drivers().Save(txCtx, driver); err != nil {
			return fmt.Errorf("save driver: %w", err)
		}
		if err := uow.Jobs().Save(txCtx, job); err != nil {
			return fmt.Errorf("save job: %w", err)
		}

		// ── 10. Stage Outbox Events ───────────────────────────────────────────
		payload := JobAcceptedPayload{
			JobID:       job.ID,
			OrderID:     job.OrderID,
			DriverID:    driver.ID,
			PassengerID: job.PassengerID,
			AcceptedAt:  acceptedAt,
			DriverMeta:  driver.Metadata,
		}

		events := []*OutboxEvent{
			// → order-service: update order status to DRIVER_ACCEPTED
			e.newOutboxEvent(driver.ID, EventDriverJobAccepted, payload, map[string]string{
				"target_service": "order-service",
				"order_id":       job.OrderID,
				"routing_key":    fmt.Sprintf("order.%s.driver_accepted", job.OrderID),
			}),
			// → matching-service: finalize the match, release hold on other drivers
			e.newOutboxEvent(driver.ID, EventDriverJobAccepted, payload, map[string]string{
				"target_service": "matching-service",
				"job_id":         job.ID,
				"routing_key":    fmt.Sprintf("matching.%s.accepted", job.ID),
			}),
			// → audit/analytics stream
			e.newOutboxEvent(driver.ID, EventDriverJobAccepted, StatusChangedPayload{
				DriverID:   driver.ID,
				JobID:      &job.ID,
				OrderID:    &job.OrderID,
				FromStatus: prevStatus,
				ToStatus:   DriverStatusAccepted,
				OccurredAt: now,
			}, map[string]string{
				"target_service": "analytics-service",
				"routing_key":    "driver.status.changed",
			}),
		}

		if err := uow.Outbox().AppendEvents(txCtx, events); err != nil {
			return fmt.Errorf("stage outbox events: %w", err)
		}

		result = &AcceptJobResult{
			DriverID:   driver.ID,
			JobID:      job.ID,
			OrderID:    job.OrderID,
			AcceptedAt: acceptedAt,
		}
		return nil
	})

	if txErr != nil {
		return nil, txErr
	}
	return result, nil
}

// ─────────────────────────────────────────────────────────────────────────────
// COMMAND HANDLER: DeclineJob
//
// Used for both manual declines and TTL-expiry auto-declines.
// Returns driver to ONLINE status so matching-service can re-offer.
// ─────────────────────────────────────────────────────────────────────────────

func (e *DriverEngine) DeclineJob(ctx context.Context, cmd DeclineJobCmd) error {
	if err := cmd.validate(); err != nil {
		return fmt.Errorf("validation: %w", err)
	}

	idemKey := e.buildIdempotencyKey("decline_job", cmd.IdempotencyKey)
	isNew, err := e.idem.SetIfAbsent(ctx, idemKey, idempotencyTTL)
	if err != nil {
		return fmt.Errorf("idempotency check: %w", err)
	}
	if !isNew {
		return nil // Already processed — idempotent no-op
	}

	lockResource := e.buildLockResource("job_decline", cmd.DriverID, cmd.JobID)
	token, err := e.lock.Acquire(ctx, lockResource, lockTTL)
	if err != nil {
		return fmt.Errorf("lock acquire: %w", err)
	}
	defer func() { _ = e.lock.Release(ctx, token) }()

	return e.uow.Execute(ctx, func(txCtx context.Context, uow UnitOfWorkContext) error {
		driver, err := uow.Drivers().FindByID(txCtx, cmd.DriverID)
		if err != nil {
			return fmt.Errorf("load driver: %w", err)
		}

		job, err := uow.Jobs().FindByID(txCtx, cmd.JobID)
		if err != nil {
			return fmt.Errorf("load job: %w", err)
		}

		// Only decline if still in OFFERED state
		if driver.Status != DriverStatusOffered {
			// Already transitioned — treat as idempotent success
			return nil
		}

		now := e.clock.Now()
		prevStatus := driver.Status
		driver.Status = DriverStatusOnline
		driver.CurrentJobID = nil
		driver.Version++
		driver.LastUpdatedAt = now

		if err := uow.Drivers().Save(txCtx, driver); err != nil {
			return fmt.Errorf("save driver: %w", err)
		}

		declinePayload := JobDeclinedPayload{
			JobID:      job.ID,
			OrderID:    job.OrderID,
			DriverID:   driver.ID,
			DeclinedAt: now,
			Reason:     cmd.Reason,
			IsExpired:  cmd.IsExpired,
		}

		events := []*OutboxEvent{
			// → matching-service: driver declined, try next candidate
			e.newOutboxEvent(driver.ID, EventDriverJobDeclined, declinePayload, map[string]string{
				"target_service": "matching-service",
				"job_id":         job.ID,
				"routing_key":    fmt.Sprintf("matching.%s.declined", job.ID),
			}),
			e.newOutboxEvent(driver.ID, EventDriverJobDeclined, StatusChangedPayload{
				DriverID:   driver.ID,
				JobID:      &job.ID,
				OrderID:    &job.OrderID,
				FromStatus: prevStatus,
				ToStatus:   DriverStatusOnline,
				OccurredAt: now,
			}, map[string]string{
				"target_service": "analytics-service",
				"routing_key":    "driver.status.changed",
			}),
		}

		return uow.Outbox().AppendEvents(txCtx, events)
	})
}

// ─────────────────────────────────────────────────────────────────────────────
// COMMAND HANDLER: UpdateStatus
//
// Generic handler for: ARRIVED_AT, IN_PROGRESS, COMPLETED, CANCELLED,
// ONLINE/OFFLINE transitions.
// ─────────────────────────────────────────────────────────────────────────────

func (e *DriverEngine) UpdateStatus(ctx context.Context, cmd UpdateStatusCmd) error {
	if err := cmd.validate(); err != nil {
		return fmt.Errorf("validation: %w", err)
	}

	idemKey := e.buildIdempotencyKey("update_status", cmd.IdempotencyKey)
	isNew, err := e.idem.SetIfAbsent(ctx, idemKey, idempotencyTTL)
	if err != nil {
		return fmt.Errorf("idempotency check: %w", err)
	}
	if !isNew {
		return nil
	}

	lockResource := e.buildLockResource("status_update", cmd.DriverID)
	token, err := e.lock.Acquire(ctx, lockResource, lockTTL)
	if err != nil {
		return fmt.Errorf("lock acquire: %w", err)
	}
	defer func() { _ = e.lock.Release(ctx, token) }()

	return e.uow.Execute(ctx, func(txCtx context.Context, uow UnitOfWorkContext) error {
		driver, err := uow.Drivers().FindByID(txCtx, cmd.DriverID)
		if err != nil {
			return fmt.Errorf("load driver: %w", err)
		}

		if !canTransition(driver.Status, cmd.TargetStatus) {
			return fmt.Errorf(
				"driver %s: cannot transition %s → %s: %w",
				driver.ID, driver.Status, cmd.TargetStatus, ErrInvalidTransition,
			)
		}

		now := e.clock.Now()
		prevStatus := driver.Status
		driver.Status = cmd.TargetStatus
		driver.Version++
		driver.LastUpdatedAt = now

		// Clear job reference on terminal/re-queuing states
		if cmd.TargetStatus == DriverStatusCompleted ||
			cmd.TargetStatus == DriverStatusCancelled ||
			cmd.TargetStatus == DriverStatusOnline {
			driver.CurrentJobID = nil
		}

		if err := uow.Drivers().Save(txCtx, driver); err != nil {
			return fmt.Errorf("save driver: %w", err)
		}

		eventType := e.resolveEventType(cmd.TargetStatus)
		payload := StatusChangedPayload{
			DriverID:   driver.ID,
			JobID:      cmd.JobID,
			FromStatus: prevStatus,
			ToStatus:   cmd.TargetStatus,
			OccurredAt: now,
		}

		targets := e.resolveTargetServices(cmd.TargetStatus)
		events := make([]*OutboxEvent, 0, len(targets)+1)
		for _, svc := range targets {
			events = append(events, e.newOutboxEvent(driver.ID, eventType, payload, map[string]string{
				"target_service": svc,
				"routing_key":    fmt.Sprintf("driver.%s.%s", driver.ID, string(cmd.TargetStatus)),
			}))
		}

		return uow.Outbox().AppendEvents(txCtx, events)
	})
}

// ─────────────────────────────────────────────────────────────────────────────
// HELPERS
// ─────────────────────────────────────────────────────────────────────────────

// buildIdempotencyKey produces a namespaced, hash-stable key.
func (e *DriverEngine) buildIdempotencyKey(operation, clientKey string) string {
	raw := fmt.Sprintf("driver_engine:%s:%s", operation, clientKey)
	hash := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(hash[:])
}

// buildLockResource produces a canonical distributed lock key.
func (e *DriverEngine) buildLockResource(operation string, parts ...string) string {
	key := fmt.Sprintf("lock:driver_engine:%s", operation)
	for _, p := range parts {
		key += ":" + p
	}
	return key
}

// newOutboxEvent creates a stamped outbox event with a unique ID.
func (e *DriverEngine) newOutboxEvent(
	aggregateID string,
	eventType EventType,
	payload any,
	headers map[string]string,
) *OutboxEvent {
	now := e.clock.Now()
	idemKey := fmt.Sprintf("%s:%s:%d", aggregateID, string(eventType), now.UnixNano())
	return &OutboxEvent{
		ID:             uuid.NewString(),
		AggregateID:    aggregateID,
		AggregateType:  "driver",
		EventType:      eventType,
		Payload:        payload,
		Headers:        headers,
		IdempotencyKey: idemKey,
		CreatedAt:      now,
		RetryCount:     0,
	}
}

// resolveEventType maps target status to domain event type.
func (e *DriverEngine) resolveEventType(status DriverStatus) EventType {
	m := map[DriverStatus]EventType{
		DriverStatusOnline:     EventDriverWentOnline,
		DriverStatusOffline:    EventDriverWentOffline,
		DriverStatusArrivedAt:  EventDriverArrived,
		DriverStatusInProgress: EventDriverTripStarted,
		DriverStatusCompleted:  EventDriverJobCompleted,
		DriverStatusCancelled:  EventDriverJobCancelled,
	}
	if et, ok := m[status]; ok {
		return et
	}
	return EventType(fmt.Sprintf("driver.status.%s", status))
}

// resolveTargetServices returns downstream consumers for a given status transition.
func (e *DriverEngine) resolveTargetServices(status DriverStatus) []string {
	switch status {
	case DriverStatusArrivedAt, DriverStatusInProgress, DriverStatusCompleted:
		return []string{"order-service", "analytics-service"}
	case DriverStatusCancelled:
		return []string{"order-service", "matching-service", "analytics-service"}
	case DriverStatusOnline, DriverStatusOffline:
		return []string{"matching-service", "analytics-service"}
	default:
		return []string{"analytics-service"}
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// CIRCUIT BREAKER WRAPPER — for external outbox flush calls
// ─────────────────────────────────────────────────────────────────────────────

// OutboxFlusher wraps an outbox relay behind the engine's circuit breaker.
// Used by the background relay goroutine — NOT in the hot path.
type OutboxFlusher struct {
	relay   func(ctx context.Context, events []*OutboxEvent) error
	breaker *CircuitBreaker
}

// NewOutboxFlusher wraps a relay function with circuit breaker protection.
func NewOutboxFlusher(
	relay func(ctx context.Context, events []*OutboxEvent) error,
	breaker *CircuitBreaker,
) *OutboxFlusher {
	return &OutboxFlusher{relay: relay, breaker: breaker}
}

// Flush dispatches events through the circuit breaker.
func (f *OutboxFlusher) Flush(ctx context.Context, events []*OutboxEvent) error {
	return f.breaker.Execute(func() error {
		return f.relay(ctx, events)
	})
}

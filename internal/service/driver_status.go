package service

import (
	"log/slog"
	"sync"
)

// DriverStatusService interface
type DriverStatusService interface {
	SetOnline(driverID string, online bool)
	IsOnline(driverID string) bool
	GetAllOnlineDrivers() []string
}

// driverStatusService implementation (thread-safe)
type driverStatusService struct {
	logger *slog.Logger
	mu     sync.RWMutex
	status map[string]bool
}

func NewDriverStatusService(logger *slog.Logger) DriverStatusService {
	return &driverStatusService{
		logger: logger,
		status: make(map[string]bool),
	}
}

func (s *driverStatusService) SetOnline(driverID string, online bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status[driverID] = online
	s.logger.Info("Driver status updated",
		slog.String("driver_id", driverID),
		slog.Bool("online", online),
	)
}

func (s *driverStatusService) IsOnline(driverID string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	status, ok := s.status[driverID]
	return ok && status
}

func (s *driverStatusService) GetAllOnlineDrivers() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	drivers := make([]string, 0)
	for id, online := range s.status {
		if online {
			drivers = append(drivers, id)
		}
	}
	return drivers
}

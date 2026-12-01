// Package backend implements the experimental HTTP backend.
package backend

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"load-balancing-research/internal/config"
	"load-balancing-research/internal/metrics"
)

var errQueueFull = errors.New("backend queue is full")

// Server limits processing concurrency and keeps a bounded FIFO waiting queue.
// Each HTTP handler executes the simulated work only after receiving a permit.
type Server struct {
	id            string
	workers       int
	queueCapacity int
	baseMS        float64
	multiplier    float64
	distribution  config.ServiceDistribution
	seed          int64

	mu        sync.Mutex
	waiting   list.List
	busy      int
	completed int64
	rejected  int64
	canceled  int64
	factor    float64
}

type waiter struct {
	ready chan struct{}
	entry *list.Element
}

// New creates a backend without opening any sockets or starting background work.
func New(settings config.Backend, load config.Load, seed int64) (*Server, error) {
	if strings.TrimSpace(settings.ID) == "" {
		return nil, errors.New("backend ID is required")
	}
	if settings.Workers <= 0 || settings.QueueCapacity < 0 {
		return nil, errors.New("workers must be positive and queue capacity non-negative")
	}
	if !validDurationMS(settings.ServiceTimeMS) ||
		math.IsNaN(load.LongRequestMultiplier) || load.LongRequestMultiplier < 1 ||
		!validDurationMS(settings.ServiceTimeMS*load.LongRequestMultiplier) {
		return nil, errors.New("invalid base service time or long request multiplier")
	}
	switch load.ServiceDistribution {
	case config.ServiceFixed, config.ServiceExponential:
	default:
		return nil, fmt.Errorf("unsupported service distribution %q", load.ServiceDistribution)
	}

	return &Server{
		id:            settings.ID,
		workers:       settings.Workers,
		queueCapacity: settings.QueueCapacity,
		baseMS:        settings.ServiceTimeMS,
		multiplier:    load.LongRequestMultiplier,
		distribution:  load.ServiceDistribution,
		seed:          seed,
		factor:        1,
	}, nil
}

// Handler returns the HTTP API of the backend.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /process", s.handleProcess)
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("POST /control/slowdown", s.handleSlowdown)
	return mux
}

// acquire either reserves a worker, waits in FIFO order, or rejects the request.
func (s *Server) acquire(ctx context.Context) error {
	s.mu.Lock()
	if err := ctx.Err(); err != nil {
		s.canceled++
		s.mu.Unlock()
		return err
	}
	if s.busy < s.workers && s.waiting.Len() == 0 {
		s.busy++
		s.mu.Unlock()
		return nil
	}
	if s.waiting.Len() >= s.queueCapacity {
		s.rejected++
		s.mu.Unlock()
		return errQueueFull
	}

	w := &waiter{ready: make(chan struct{})}
	w.entry = s.waiting.PushBack(w)
	s.mu.Unlock()

	select {
	case <-w.ready:
		// The worker is reserved even if cancellation happens concurrently.
		// The caller must release it, including on cancellation.
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		if w.entry != nil {
			s.waiting.Remove(w.entry)
			w.entry = nil
			s.canceled++
		} else {
			// A worker was assigned while cancellation was being observed.
			s.releaseLocked(false)
		}
		s.mu.Unlock()
		return ctx.Err()
	}
}

func (s *Server) release(success bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseLocked(success)
}

// releaseLocked releases exactly one reserved worker and grants it to the
// oldest waiter, if any. s.mu must be held by the caller.
func (s *Server) releaseLocked(success bool) {
	s.busy--
	if success {
		s.completed++
	} else {
		s.canceled++
	}

	if entry := s.waiting.Front(); entry != nil {
		w := entry.Value.(*waiter)
		s.waiting.Remove(entry)
		w.entry = nil
		s.busy++
		close(w.ready)
	}
}

// SetSlowdown changes the base mean service time for future processing starts.
// Already running timers are not modified; a factor of 1 restores the base.
func (s *Server) SetSlowdown(factor float64) error {
	if math.IsNaN(factor) || factor < 1 ||
		!validDurationMS(s.baseMS*factor*s.multiplier) {
		return errors.New("slowdown factor must be finite, at least 1, and produce a valid service time")
	}

	s.mu.Lock()
	s.factor = factor
	s.mu.Unlock()
	return nil
}

// Snapshot returns a consistent snapshot of the queue, workers and counters.
func (s *Server) Snapshot() metrics.ServerSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	return metrics.ServerSnapshot{
		Timestamp:      time.Now().UTC(),
		BackendID:      s.id,
		ActiveRequests: int64(s.busy) + int64(s.waiting.Len()),
		BusyWorkers:    int64(s.busy),
		QueueLength:    int64(s.waiting.Len()),
		CompletedTotal: s.completed,
		RejectedTotal:  s.rejected,
		CanceledTotal:  s.canceled,
		ServiceTimeMS:  s.baseMS * s.factor,
	}
}

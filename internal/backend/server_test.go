package backend

import (
	"context"
	"errors"
	"testing"
	"time"

	"load-balancing-research/internal/config"
	"load-balancing-research/internal/model"
)

func newTestBackend(t *testing.T, workers, capacity int, ms float64, distribution config.ServiceDistribution) *Server {
	t.Helper()
	s, err := New(config.Backend{
		ID:            "test-backend",
		Workers:       workers,
		QueueCapacity: capacity,
		ServiceTimeMS: ms,
	}, config.Load{
		ServiceDistribution:   distribution,
		LongRequestMultiplier: 5,
	}, 42)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func waitForState(t *testing.T, s *Server, busy, queued int64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		snapshot := s.Snapshot()
		if snapshot.BusyWorkers == busy && snapshot.QueueLength == queued {
			if snapshot.ActiveRequests != busy+queued {
				t.Fatalf("inconsistent active requests: %+v", snapshot)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("wanted busy=%d, queued=%d; got %+v", busy, queued, snapshot)
		}
		time.Sleep(time.Millisecond)
	}
}

func receive(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("request did not finish")
		return nil
	}
}

func TestFIFOAndQueueLimit(t *testing.T) {
	s := newTestBackend(t, 1, 2, 10, config.ServiceFixed)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := s.acquire(ctx); err != nil {
		t.Fatal(err)
	}

	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- s.acquire(ctx) }()
	waitForState(t, s, 1, 1)
	go func() { second <- s.acquire(ctx) }()
	waitForState(t, s, 1, 2)

	if err := s.acquire(ctx); !errors.Is(err, errQueueFull) {
		t.Fatalf("expected full queue, got %v", err)
	}

	s.release(true)
	if err := receive(t, first); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-second:
		t.Fatalf("second request admitted before first released its worker: %v", err)
	default:
	}
	waitForState(t, s, 1, 1)

	s.release(true)
	if err := receive(t, second); err != nil {
		t.Fatal(err)
	}
	s.release(true)
	waitForState(t, s, 0, 0)

	snapshot := s.Snapshot()
	if snapshot.CompletedTotal != 3 || snapshot.RejectedTotal != 1 || snapshot.CanceledTotal != 0 {
		t.Fatalf("unexpected counters: %+v", snapshot)
	}
}

func TestMultipleWorkersWithoutQueue(t *testing.T) {
	s := newTestBackend(t, 2, 0, 10, config.ServiceFixed)
	for i := 0; i < 2; i++ {
		if err := s.acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	waitForState(t, s, 2, 0)

	if err := s.acquire(context.Background()); !errors.Is(err, errQueueFull) {
		t.Fatalf("expected full queue, got %v", err)
	}
	s.release(true)
	if err := s.acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	s.release(true)
	s.release(true)
	waitForState(t, s, 0, 0)
}

func TestCanceledQueuedRequestFreesCapacity(t *testing.T) {
	s := newTestBackend(t, 1, 1, 10, config.ServiceFixed)
	if err := s.acquire(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- s.acquire(ctx) }()
	waitForState(t, s, 1, 1)

	cancel()
	if err := receive(t, result); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	waitForState(t, s, 1, 0)

	s.release(true)
	waitForState(t, s, 0, 0)
	if s.Snapshot().CanceledTotal != 1 {
		t.Fatalf("unexpected counters: %+v", s.Snapshot())
	}
}

func TestCancellationRacingWithGrant(t *testing.T) {
	s := newTestBackend(t, 1, 1, 10, config.ServiceFixed)

	for i := 0; i < 25; i++ {
		if err := s.acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		go func() {
			err := s.acquire(ctx)
			if err == nil {
				// A grant can win the race with cancellation. The handler is
				// then responsible for releasing the assigned permit.
				<-ctx.Done()
				s.release(false)
			}
			result <- err
		}()
		waitForState(t, s, 1, 1)
		cancel()
		s.release(true)

		if err := receive(t, result); err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected error: %v", err)
		}
		waitForState(t, s, 0, 0)
	}

	snapshot := s.Snapshot()
	if snapshot.CompletedTotal != 25 || snapshot.CanceledTotal != 25 {
		t.Fatalf("unexpected counters: %+v", snapshot)
	}
}

func TestFixedServiceDurationAndSlowdown(t *testing.T) {
	s := newTestBackend(t, 1, 0, 10, config.ServiceFixed)
	short := model.ProcessRequest{RequestID: "req-1", RequestType: model.RequestShort}
	long := model.ProcessRequest{RequestID: "req-1", RequestType: model.RequestLong}
	if d := s.serviceDuration(short); d != 10*time.Millisecond {
		t.Fatalf("short duration = %s", d)
	}
	if d := s.serviceDuration(long); d != 50*time.Millisecond {
		t.Fatalf("long duration = %s", d)
	}
	if err := s.SetSlowdown(3); err != nil {
		t.Fatal(err)
	}
	if d := s.serviceDuration(long); d != 150*time.Millisecond {
		t.Fatalf("slow long duration = %s", d)
	}
	if err := s.SetSlowdown(1); err != nil {
		t.Fatal(err)
	}
	if err := s.SetSlowdown(0); err == nil {
		t.Fatal("invalid slowdown accepted")
	}
	if d := s.serviceDuration(short); d != 10*time.Millisecond {
		t.Fatalf("restored duration = %s", d)
	}
}

func TestExponentialServiceReproducible(t *testing.T) {
	a := newTestBackend(t, 1, 0, 10, config.ServiceExponential)
	b := newTestBackend(t, 1, 0, 10, config.ServiceExponential)
	req := model.ProcessRequest{RequestID: "paired-req", RequestType: model.RequestShort}
	if a.serviceDuration(req) != b.serviceDuration(req) {
		t.Fatal("identical seed and request IDs must produce identical samples")
	}
	req.RequestID = "another-request"
	if a.serviceDuration(req) == a.serviceDuration(model.ProcessRequest{RequestID: "paired-req", RequestType: model.RequestShort}) {
		t.Fatal("different request IDs unexpectedly produced identical samples")
	}
}

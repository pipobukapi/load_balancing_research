package balancer

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"load-balancing-research/internal/algorithm"
	"load-balancing-research/internal/config"
)

func testSettings() []config.Backend {
	return []config.Backend{
		{ID: "one", Port: 8081},
		{ID: "two", Port: 8082},
	}
}

// observingSelector verifies that each assignment was already reserved before
// the next concurrent call to Select. It is not a research algorithm.
type observingSelector struct {
	seen int64
}

func (s *observingSelector) Name() string { return "observing" }

func (s *observingSelector) Select(c algorithm.Candidates) (int, error) {
	if c.Len() != 2 || c.ID(0) != "one" || c.InFlight(0) != s.seen {
		return -1, fmt.Errorf("inconsistent candidate view: expected %d reservations", s.seen)
	}
	s.seen++
	return 0, nil
}

func TestRegistryConcurrentReservation(t *testing.T) {
	selector := &observingSelector{}
	registry, err := newRegistry(testSettings(), selector)
	if err != nil {
		t.Fatal(err)
	}

	const n = 100
	results := make(chan *backendEntry, n)
	errs := make(chan error, n)
	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			entry, err := registry.reserve()
			if err != nil {
				errs <- err
				return
			}
			results <- entry
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	snapshot := registry.snapshot()
	first := snapshot.Backends[0]
	if first.InFlight != n || first.AssignedTotal != n || first.FinishedTotal != 0 {
		t.Fatalf("unexpected reserved state: %+v", first)
	}

	for entry := range results {
		wg.Add(1)
		go func(entry *backendEntry) {
			defer wg.Done()
			registry.release(entry)
		}(entry)
	}
	wg.Wait()

	first = registry.snapshot().Backends[0]
	if first.InFlight != 0 || first.AssignedTotal != n || first.FinishedTotal != n {
		t.Fatalf("unexpected final state: %+v", first)
	}
	if second := registry.snapshot().Backends[1]; second.AssignedTotal != 0 {
		t.Fatalf("unexpected assignment to second backend: %+v", second)
	}
}

type badSelector struct {
	index int
	err   error
}

func (badSelector) Name() string { return "bad" }
func (s badSelector) Select(algorithm.Candidates) (int, error) {
	return s.index, s.err
}

func TestRegistrySelectionFailureDoesNotReserve(t *testing.T) {
	for _, selector := range []algorithm.Selector{
		badSelector{index: -1},
		badSelector{index: 99},
		badSelector{err: errors.New("selection failed")},
	} {
		registry, err := newRegistry(testSettings(), selector)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := registry.reserve(); err == nil {
			t.Fatal("invalid selection accepted")
		}
		if first := registry.snapshot().Backends[0]; first.AssignedTotal != 0 || first.InFlight != 0 {
			t.Fatalf("failed selection was counted: %+v", first)
		}
	}
}

func TestRegistryValidation(t *testing.T) {
	for _, backends := range [][]config.Backend{
		nil,
		{{ID: "", Port: 8081}},
		{{ID: "one", Port: 0}},
		{{ID: "one", Port: 8081}, {ID: "one", Port: 8082}},
		{{ID: "one", Port: 8081}, {ID: "two", Port: 8081}},
	} {
		if _, err := newRegistry(backends, algorithm.First{}); err == nil {
			t.Fatalf("invalid backends accepted: %+v", backends)
		}
	}
	if _, err := newRegistry(testSettings(), nil); err == nil {
		t.Fatal("nil selector accepted")
	}
}

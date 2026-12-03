// Package balancer implements the routing and HTTP reverse proxy.
package balancer

import (
	"errors"
	"fmt"
	"net"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"load-balancing-research/internal/algorithm"
	"load-balancing-research/internal/config"
	"load-balancing-research/internal/metrics"
)

type backendEntry struct {
	id     string
	target *url.URL
	proxy  *httputil.ReverseProxy

	inFlight      int64
	assignedTotal int64
	finishedTotal int64
}

// registry owns all backend entries and the selector. The mutex synchronizes
// selection, reservation, completion and snapshots.
type registry struct {
	mu        sync.Mutex
	entries   []*backendEntry
	selector  algorithm.Selector
	algorithm string
}

func newRegistry(backends []config.Backend, selector algorithm.Selector) (*registry, error) {
	if selector == nil || strings.TrimSpace(selector.Name()) == "" {
		return nil, errors.New("a named selector is required")
	}
	if len(backends) == 0 {
		return nil, algorithm.ErrNoBackends
	}

	r := &registry{
		entries:   make([]*backendEntry, 0, len(backends)),
		selector:  selector,
		algorithm: selector.Name(),
	}

	ids := make(map[string]bool, len(backends))
	ports := make(map[int]bool, len(backends))
	for _, settings := range backends {
		if strings.TrimSpace(settings.ID) == "" || ids[settings.ID] {
			return nil, fmt.Errorf("invalid or duplicate backend ID %q", settings.ID)
		}
		if settings.Port < 1 || settings.Port > 65535 || ports[settings.Port] {
			return nil, fmt.Errorf("invalid or duplicate backend port %d", settings.Port)
		}
		ids[settings.ID] = true
		ports[settings.Port] = true

		r.entries = append(r.entries, &backendEntry{
			id: settings.ID,
			target: &url.URL{
				Scheme: "http",
				Host:   net.JoinHostPort("127.0.0.1", strconv.Itoa(settings.Port)),
			},
		})
	}

	return r, nil
}

// candidateView is only accessed while the registry lock is held. Unlike a
// copied snapshot it does not require scanning all backends for every request.
type candidateView struct {
	entries []*backendEntry
}

func (v candidateView) Len() int {
	return len(v.entries)
}

func (v candidateView) ID(index int) string {
	return v.entries[index].id
}

func (v candidateView) InFlight(index int) int64 {
	return v.entries[index].inFlight
}

func (r *registry) reserve() (*backendEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	index, err := r.selector.Select(candidateView{entries: r.entries})
	if err != nil {
		return nil, err
	}
	if index < 0 || index >= len(r.entries) {
		return nil, fmt.Errorf("selector returned invalid backend index %d", index)
	}
	entry := r.entries[index]
	entry.inFlight++
	entry.assignedTotal++
	return entry, nil
}

// release is called exactly once for each successful reservation.
func (r *registry) release(entry *backendEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entry.inFlight--
	entry.finishedTotal++
}

func (r *registry) snapshot() metrics.BalancerSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()

	snapshot := metrics.BalancerSnapshot{
		Timestamp: time.Now().UTC(),
		Algorithm: r.algorithm,
		Backends:  make([]metrics.BalancerBackendSnapshot, 0, len(r.entries)),
	}

	for _, entry := range r.entries {
		snapshot.Backends = append(snapshot.Backends, metrics.BalancerBackendSnapshot{
			BackendID:     entry.id,
			InFlight:      entry.inFlight,
			AssignedTotal: entry.assignedTotal,
			FinishedTotal: entry.finishedTotal,
		})
	}

	return snapshot
}

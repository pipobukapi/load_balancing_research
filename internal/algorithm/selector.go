// Package algorithm defines server selection independent of the HTTP proxy.
package algorithm

import "errors"

var ErrNoBackends = errors.New("no backends available")

// Candidates is a read-only view of the available backends. Indices are stable
// for the lifetime of the registry. The view is valid only during Select;
// implementations must not retain it or use it from another goroutine.
type Candidates interface {
	Len() int
	ID(index int) string
	InFlight(index int) int64
}

// Selector chooses a backend index. The balancer serializes Select calls
// together with request reservation, so a selector can safely maintain state
// provided the instance belongs to a single balancer.
type Selector interface {
	Name() string
	Select(candidates Candidates) (int, error)
}

// First is a temporary smoke-test selector, not a research algorithm.
type First struct{}

func (First) Name() string {
	return "first_backend"
}

func (First) Select(candidates Candidates) (int, error) {
	if candidates.Len() == 0 {
		return -1, ErrNoBackends
	}
	return 0, nil
}

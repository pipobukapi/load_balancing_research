package algorithm

import (
	"fmt"
	"math/rand"
)

type RoundRobin struct{ next int }

func (*RoundRobin) Name() string { return "round_robin" }
func (s *RoundRobin) Select(c Candidates) (int, error) {
	n := c.Len()
	if n == 0 {
		return -1, ErrNoBackends
	}
	i := s.next % n
	s.next = (i + 1) % n
	return i, nil
}

type LeastConnections struct{ rng *rand.Rand }

func NewLeastConnections(seed int64) *LeastConnections {
	return &LeastConnections{rand.New(rand.NewSource(seed))}
}
func (*LeastConnections) Name() string { return "least_connections" }
func (s *LeastConnections) Select(c Candidates) (int, error) {
	n := c.Len()
	if n == 0 {
		return -1, ErrNoBackends
	}
	best := 0
	min := c.InFlight(0)
	ties := 1
	for i := 1; i < n; i++ {
		v := c.InFlight(i)
		if v < min {
			best, min, ties = i, v, 1
		} else if v == min {
			ties++
			if s.rng.Intn(ties) == 0 {
				best = i
			}
		}
	}
	return best, nil
}

type PowerOfTwoChoices struct{ rng *rand.Rand }

func NewPowerOfTwoChoices(seed int64) *PowerOfTwoChoices {
	return &PowerOfTwoChoices{rand.New(rand.NewSource(seed))}
}
func (*PowerOfTwoChoices) Name() string { return "power_of_two_choices" }
func (s *PowerOfTwoChoices) Select(c Candidates) (int, error) {
	n := c.Len()
	if n == 0 {
		return -1, ErrNoBackends
	}
	if n == 1 {
		return 0, nil
	}
	a := s.rng.Intn(n)
	b := s.rng.Intn(n - 1)
	if b >= a {
		b++
	}
	x, y := c.InFlight(a), c.InFlight(b)
	if y < x || (x == y && s.rng.Intn(2) == 0) {
		return b, nil
	}
	return a, nil
}

func New(name string, seed int64) (Selector, error) {
	switch name {
	case "first_backend":
		return First{}, nil
	case "round_robin":
		return &RoundRobin{}, nil
	case "least_connections":
		return NewLeastConnections(seed), nil
	case "power_of_two_choices":
		return NewPowerOfTwoChoices(seed), nil
	default:
		return nil, fmt.Errorf("unknown algorithm %q", name)
	}
}

package algorithm

import (
	"errors"
	"strconv"
	"testing"
)

type loads []int64

func (c loads) Len() int             { return len(c) }
func (c loads) ID(i int) string      { return strconv.Itoa(i) }
func (c loads) InFlight(i int) int64 { return c[i] }
func TestResearchSelectors(t *testing.T) {
	for _, name := range []string{"round_robin", "least_connections", "power_of_two_choices"} {
		t.Run(name, func(t *testing.T) {
			s, _ := New(name, 42)
			if _, e := s.Select(loads{}); !errors.Is(e, ErrNoBackends) {
				t.Fatal(e)
			}
			if i, e := s.Select(loads{9}); i != 0 || e != nil {
				t.Fatal(i, e)
			}
			a, _ := New(name, 42)
			b, _ := New(name, 42)
			seen := map[int]bool{}
			for j := 0; j < 300; j++ {
				i, e := a.Select(loads{0, 0, 0})
				k, _ := b.Select(loads{0, 0, 0})
				if e != nil || i < 0 || i >= 3 || i != k {
					t.Fatal(i, k, e)
				}
				seen[i] = true
			}
			if len(seen) != 3 {
				t.Fatal(seen)
			}
		})
	}
	if _, e := New("invalid", 0); e == nil {
		t.Fatal("expected error")
	}
}
func TestRoundRobinOrder(t *testing.T) {
	s := &RoundRobin{}
	for j := 0; j < 12; j++ {
		i, e := s.Select(loads{9, 0, 3})
		if e != nil || i != j%3 {
			t.Fatal(i, e)
		}
	}
}
func TestLeastConnectionsMinimum(t *testing.T) {
	s := NewLeastConnections(1)
	for j := 0; j < 100; j++ {
		i, e := s.Select(loads{9, 2, 2, 5})
		if e != nil || (i != 1 && i != 2) {
			t.Fatal(i, e)
		}
	}
}
func TestPowerOfTwoDistinct(t *testing.T) {
	s := NewPowerOfTwoChoices(1)
	for j := 0; j < 100; j++ {
		i, e := s.Select(loads{9, 1})
		if e != nil || i != 1 {
			t.Fatal(i, e)
		}
	}
}

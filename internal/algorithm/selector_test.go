package algorithm

import (
	"errors"
	"testing"
)

type testCandidates []string

func (c testCandidates) Len() int             { return len(c) }
func (c testCandidates) ID(index int) string  { return c[index] }
func (c testCandidates) InFlight(_ int) int64 { return 0 }

func TestFirst(t *testing.T) {
	selector := First{}
	if index, err := selector.Select(testCandidates{"one", "two"}); err != nil || index != 0 {
		t.Fatalf("Select() = %d, %v; want index 0", index, err)
	}
	if _, err := selector.Select(testCandidates{}); !errors.Is(err, ErrNoBackends) {
		t.Fatalf("empty candidate list: %v", err)
	}
}

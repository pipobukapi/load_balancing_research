package backend

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"time"

	"load-balancing-research/internal/config"
	"load-balancing-research/internal/model"
)

const maxServiceMS = float64((1<<63 - 1) / int64(time.Millisecond))

func validDurationMS(ms float64) bool {
	return !math.IsNaN(ms) && ms >= 1.0/float64(time.Millisecond) && ms <= maxServiceMS
}

// serviceDuration samples the service duration when work begins. The random
// quantile depends only on the run seed and request ID, so concurrent scheduling
// does not change the sample and paired algorithm runs can share it.
func (s *Server) serviceDuration(req model.ProcessRequest) time.Duration {
	s.mu.Lock()
	meanMS := s.baseMS * s.factor
	s.mu.Unlock()

	if req.RequestType == model.RequestLong {
		meanMS *= s.multiplier
	}

	if s.distribution == config.ServiceExponential {
		var seedBytes [8]byte
		binary.LittleEndian.PutUint64(seedBytes[:], uint64(s.seed))
		hash := sha256.New()
		hash.Write(seedBytes[:])
		hash.Write([]byte(req.RequestID))
		sum := hash.Sum(nil)
		// Use a uniform fraction in [0, 1); the exponential mean is 1.
		u := float64(binary.LittleEndian.Uint64(sum[:8])>>11) / (1 << 53)
		meanMS *= -math.Log1p(-u)
	}

	nanos := meanMS * float64(time.Millisecond)
	if nanos >= float64(1<<63) {
		return time.Duration(1<<63 - 1)
	}
	if nanos < 1 {
		return time.Nanosecond
	}
	return time.Duration(nanos)
}

func waitForService(ctx context.Context, duration time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

func milliseconds(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}

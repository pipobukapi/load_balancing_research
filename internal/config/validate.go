package config

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"time"
)

var validID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

const (
	maxDurationSec = int64(1<<63-1) / int64(time.Second)
	maxDurationMS  = int64(1<<63-1) / int64(time.Millisecond)
)

// Validate checks the experiment settings before any components are started.
func (cfg Config) Validate() error {
	if !validID.MatchString(cfg.ExperimentID) {
		return errors.New("experiment_id: expected letters, digits, underscores or hyphens, starting with a letter or digit")
	}

	if len(cfg.Algorithms) == 0 {
		return errors.New("algorithms: at least one algorithm is required")
	}

	algorithms := make(map[Algorithm]bool, len(cfg.Algorithms))
	for _, algorithm := range cfg.Algorithms {
		switch algorithm {
		case RoundRobin, LeastConnections, PowerOfTwoChoices:
		default:
			return fmt.Errorf("algorithms: unsupported algorithm %q", algorithm)
		}

		if algorithms[algorithm] {
			return fmt.Errorf("algorithms: duplicate algorithm %q", algorithm)
		}
		algorithms[algorithm] = true
	}

	if cfg.Repetitions <= 0 {
		return errors.New("repetitions: must be positive")
	}

	if !validPort(cfg.Balancer.Port) {
		return errors.New("balancer.port: must be between 1 and 65535")
	}

	if len(cfg.Backends) == 0 {
		return errors.New("backends: at least one backend is required")
	}

	if err := cfg.Load.validate(); err != nil {
		return err
	}

	ports := map[int]bool{cfg.Balancer.Port: true}
	ids := make(map[string]bool, len(cfg.Backends))

	for i, backend := range cfg.Backends {
		field := fmt.Sprintf("backends[%d]", i)

		if !validID.MatchString(backend.ID) {
			return fmt.Errorf("%s.id: invalid identifier", field)
		}
		if ids[backend.ID] {
			return fmt.Errorf("%s.id: duplicate backend ID %q", field, backend.ID)
		}
		ids[backend.ID] = true

		if !validPort(backend.Port) {
			return fmt.Errorf("%s.port: must be between 1 and 65535", field)
		}
		if ports[backend.Port] {
			return fmt.Errorf("%s.port: port %d is already used", field, backend.Port)
		}
		ports[backend.Port] = true

		if backend.Workers <= 0 {
			return fmt.Errorf("%s.workers: must be positive", field)
		}
		if backend.QueueCapacity < 0 {
			return fmt.Errorf("%s.queue_capacity: must be non-negative", field)
		}
		if !validServiceTime(backend.ServiceTimeMS) || !validServiceTime(backend.ServiceTimeMS*cfg.Load.LongRequestMultiplier) {
			return fmt.Errorf("%s.service_time_ms: must be positive and fit in time.Duration after applying the long request multiplier", field)
		}

		previous := -1
		for j, event := range backend.Slowdowns {
			eventField := fmt.Sprintf("%s.slowdowns[%d]", field, j)
			if err := validateEventTime(event.AtSec, previous, cfg.Load.DurationSec); err != nil {
				return fmt.Errorf("%s.at_sec: %w", eventField, err)
			}
			if !finite(event.Factor) || event.Factor < 1 {
				return fmt.Errorf("%s.factor: must be finite and at least 1", eventField)
			}
			if !validServiceTime(backend.ServiceTimeMS * cfg.Load.LongRequestMultiplier * event.Factor) {
				return fmt.Errorf("%s.factor: resulting service time exceeds time.Duration", eventField)
			}
			previous = event.AtSec
		}
	}

	return nil
}

func (load Load) validate() error {
	if !positiveFinite(load.RateRPS) {
		return errors.New("load.rate_rps: must be finite and positive")
	}

	if load.DurationSec <= 0 || int64(load.DurationSec) > maxDurationSec {
		return errors.New("load.duration_sec: must be positive and fit in time.Duration")
	}

	if load.WarmupSec < 0 || int64(load.WarmupSec) > maxDurationSec-int64(load.DurationSec) {
		return errors.New("load.warmup_sec: must be non-negative; total warmup and measurement duration must fit in time.Duration")
	}

	if load.TimeoutMS <= 0 || int64(load.TimeoutMS) > maxDurationMS {
		return errors.New("load.timeout_ms: must be positive and fit in time.Duration")
	}

	if load.MaxInFlight <= 0 {
		return errors.New("load.max_in_flight: must be positive")
	}

	switch load.ArrivalDistribution {
	case ArrivalFixed, ArrivalPoisson:
	default:
		return fmt.Errorf("load.arrival_distribution: unsupported distribution %q", load.ArrivalDistribution)
	}

	switch load.ServiceDistribution {
	case ServiceFixed, ServiceExponential:
	default:
		return fmt.Errorf("load.service_distribution: unsupported distribution %q", load.ServiceDistribution)
	}

	if !finite(load.LongRequestRatio) || load.LongRequestRatio < 0 || load.LongRequestRatio > 1 {
		return errors.New("load.long_request_ratio: must be between 0 and 1")
	}

	if !finite(load.LongRequestMultiplier) || load.LongRequestMultiplier < 1 ||
		(load.LongRequestRatio > 0 && load.LongRequestMultiplier == 1) {
		return errors.New("load.long_request_multiplier: must be at least 1, and greater than 1 when long requests are enabled")
	}

	previous := -1
	for i, event := range load.RateChanges {
		if err := validateEventTime(event.AtSec, previous, load.DurationSec); err != nil {
			return fmt.Errorf("load.rate_changes[%d].at_sec: %w", i, err)
		}
		if !positiveFinite(event.RateRPS) {
			return fmt.Errorf("load.rate_changes[%d].rate_rps: must be finite and positive", i)
		}
		previous = event.AtSec
	}

	return nil
}

func validateEventTime(at, previous, duration int) error {
	if at < 0 || at >= duration {
		return errors.New("must be within the measurement interval")
	}
	if at <= previous {
		return errors.New("events must be ordered by strictly increasing time")
	}
	return nil
}

func validPort(port int) bool {
	return port >= 1 && port <= 65535
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func positiveFinite(value float64) bool {
	return finite(value) && value > 0
}

func validServiceTime(value float64) bool {
	return finite(value) && value >= 1.0/float64(time.Millisecond) && value <= float64(maxDurationMS)
}

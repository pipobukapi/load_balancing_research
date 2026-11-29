// Package config defines the configuration of an experiment.
package config

type Algorithm string

const (
	RoundRobin        Algorithm = "round_robin"
	LeastConnections  Algorithm = "least_connections"
	PowerOfTwoChoices Algorithm = "power_of_two_choices"
)

type ArrivalDistribution string

const (
	ArrivalFixed   ArrivalDistribution = "fixed"
	ArrivalPoisson ArrivalDistribution = "poisson"
)

type ServiceDistribution string

const (
	ServiceFixed       ServiceDistribution = "fixed"
	ServiceExponential ServiceDistribution = "exponential"
)

// Config contains the common settings for a series of experiment runs.
type Config struct {
	ExperimentID string      `json:"experiment_id"`
	Algorithms   []Algorithm `json:"algorithms"`
	Repetitions  int         `json:"repetitions"`
	Seed         int64       `json:"seed"`
	Balancer     Balancer    `json:"balancer"`
	Backends     []Backend   `json:"backends"`
	Load         Load        `json:"load"`
}

type Balancer struct {
	Port int `json:"port"`
}

type Backend struct {
	ID            string     `json:"id"`
	Port          int        `json:"port"`
	Workers       int        `json:"workers"`
	ServiceTimeMS float64    `json:"service_time_ms"`
	QueueCapacity int        `json:"queue_capacity"`
	Slowdowns     []Slowdown `json:"slowdowns,omitempty"`
}

// Slowdown changes the base service time by a factor, relative to the original
// service time. A factor of 1 restores the original speed.
type Slowdown struct {
	AtSec  int     `json:"at_sec"`
	Factor float64 `json:"factor"`
}

type Load struct {
	RateRPS               float64             `json:"rate_rps"`
	WarmupSec             int                 `json:"warmup_sec"`
	DurationSec           int                 `json:"duration_sec"`
	TimeoutMS             int                 `json:"timeout_ms"`
	MaxInFlight           int                 `json:"max_in_flight"`
	ArrivalDistribution   ArrivalDistribution `json:"arrival_distribution"`
	ServiceDistribution   ServiceDistribution `json:"service_distribution"`
	LongRequestRatio      float64             `json:"long_request_ratio"`
	LongRequestMultiplier float64             `json:"long_request_multiplier"`
	RateChanges           []RateChange        `json:"rate_changes,omitempty"`
}

// RateChange replaces the requested arrival rate during the measurement phase.
type RateChange struct {
	AtSec   int     `json:"at_sec"`
	RateRPS float64 `json:"rate_rps"`
}

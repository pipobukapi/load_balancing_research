// Package metrics defines the records used for experiment measurements.
package metrics

import (
	"time"

	"load-balancing-research/internal/config"
	"load-balancing-research/internal/model"
)

type Phase string

const (
	PhaseWarmup      Phase = "warmup"
	PhaseMeasurement Phase = "measurement"
)

type ErrorType string

const (
	ErrorNone             ErrorType = ""
	ErrorTimeout          ErrorType = "timeout"
	ErrorQueueFull        ErrorType = "queue_full"
	ErrorTransport        ErrorType = "transport"
	ErrorNoBackend        ErrorType = "no_backend"
	ErrorHTTP             ErrorType = "http_error"
	ErrorInvalidResponse  ErrorType = "invalid_response"
	ErrorCanceled         ErrorType = "canceled"
	ErrorGeneratorDropped ErrorType = "generator_dropped"
)

// RequestRecord stores one scheduled request, including requests never sent.
// Nil timestamps, durations or status codes represent unavailable values.
type RequestRecord struct {
	ExperimentID  string            `json:"experiment_id"`
	RunID         string            `json:"run_id"`
	RequestID     string            `json:"request_id"`
	Algorithm     config.Algorithm  `json:"algorithm"`
	BackendID     string            `json:"backend_id"`
	RequestType   model.RequestType `json:"request_type"`
	ScheduledAt   time.Time         `json:"scheduled_at"`
	StartedAt     *time.Time        `json:"started_at"`
	FinishedAt    *time.Time        `json:"finished_at"`
	LatencyMS     *float64          `json:"latency_ms"`
	QueueTimeMS   *float64          `json:"queue_time_ms"`
	ServiceTimeMS *float64          `json:"service_time_ms"`
	StatusCode    *int              `json:"status_code"`
	Success       bool              `json:"success"`
	ErrorDetail   string            `json:"error_detail,omitempty"`
	ErrorType     ErrorType         `json:"error_type"`
	Phase         Phase             `json:"phase"`
}

// ServerSnapshot captures the state of a single backend at one moment.
type ServerSnapshot struct {
	Timestamp      time.Time `json:"timestamp"`
	BackendID      string    `json:"backend_id"`
	ActiveRequests int64     `json:"active_requests"`
	BusyWorkers    int64     `json:"busy_workers"`
	QueueLength    int64     `json:"queue_length"`
	CompletedTotal int64     `json:"completed_total"`
	RejectedTotal  int64     `json:"rejected_total"`
	CanceledTotal  int64     `json:"canceled_total"`
	ServiceTimeMS  float64   `json:"service_time_ms"`
}

type RunStatus string

const (
	RunCompleted RunStatus = "completed"
	RunFailed    RunStatus = "failed"
	RunCanceled  RunStatus = "canceled"
)

type Environment struct {
	GoVersion    string `json:"go_version"`
	OS           string `json:"os"`
	Architecture string `json:"architecture"`
	CPUModel     string `json:"cpu_model"`
	LogicalCPUs  int    `json:"logical_cpus"`
	MemoryBytes  uint64 `json:"memory_bytes"`
	GitDirty     *bool  `json:"git_dirty,omitempty"`
	GitCommit    string `json:"git_commit"`
}

// RunMetadata describes the effective configuration of one run, not the
// aggregated result of the entire series.
type RunMetadata struct {
	ExperimentID string           `json:"experiment_id"`
	RunID        string           `json:"run_id"`
	Algorithm    config.Algorithm `json:"algorithm"`
	Repetition   int              `json:"repetition"`
	Seed         int64            `json:"seed"`
	StartedAt    time.Time        `json:"started_at"`
	FinishedAt   time.Time        `json:"finished_at"`
	Status       RunStatus        `json:"status"`
	Error        string           `json:"error,omitempty"`
	Config       config.Config    `json:"config"`
	Environment  Environment      `json:"environment"`
}

// BalancerSnapshot captures routing counters for all backends at one moment.
type BalancerSnapshot struct {
	Timestamp time.Time                 `json:"timestamp"`
	Algorithm string                    `json:"algorithm"`
	Backends  []BalancerBackendSnapshot `json:"backends"`
}

// BalancerBackendSnapshot counts assignments and terminated proxy requests,
// including failed or canceled requests. It does not count successful work.
type BalancerBackendSnapshot struct {
	BackendID     string `json:"backend_id"`
	InFlight      int64  `json:"in_flight"`
	AssignedTotal int64  `json:"assigned_total"`
	FinishedTotal int64  `json:"finished_total"`
}

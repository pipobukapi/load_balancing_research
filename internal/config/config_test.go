package config_test

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"load-balancing-research/internal/config"
)

func validConfig(t *testing.T) config.Config {
	t.Helper()

	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "baseline.json"))
	if err != nil {
		t.Fatalf("load baseline config: %v", err)
	}

	return cfg
}

func TestLoadBaseline(t *testing.T) {
	cfg := validConfig(t)
	if cfg.ExperimentID != "baseline" || len(cfg.Backends) != 3 || len(cfg.Algorithms) != 3 {
		t.Fatalf("unexpected baseline config: %+v", cfg)
	}
	if cfg.Load.RateRPS != 100 || cfg.Load.WarmupSec != 15 {
		t.Fatalf("unexpected load config: %+v", cfg.Load)
	}
}

func TestValidateConfig(t *testing.T) {
	tests := []struct {
		name   string
		change func(*config.Config)
		want   string
	}{
		{"empty ID", func(c *config.Config) { c.ExperimentID = "" }, "experiment_id"},
		{"unsafe ID", func(c *config.Config) { c.ExperimentID = "../test" }, "experiment_id"},
		{"no algorithms", func(c *config.Config) { c.Algorithms = nil }, "algorithms"},
		{"unknown algorithm", func(c *config.Config) { c.Algorithms[0] = "random" }, "unsupported algorithm"},
		{"duplicate algorithm", func(c *config.Config) { c.Algorithms[1] = c.Algorithms[0] }, "duplicate algorithm"},
		{"no repetitions", func(c *config.Config) { c.Repetitions = 0 }, "repetitions"},
		{"invalid balancer port", func(c *config.Config) { c.Balancer.Port = 65536 }, "balancer.port"},
		{"no backends", func(c *config.Config) { c.Backends = nil }, "backends"},
		{"empty backend ID", func(c *config.Config) { c.Backends[0].ID = "" }, "backends[0].id"},
		{"duplicate backend ID", func(c *config.Config) { c.Backends[1].ID = c.Backends[0].ID }, "duplicate backend ID"},
		{"invalid backend port", func(c *config.Config) { c.Backends[0].Port = 0 }, "backends[0].port"},
		{"balancer port conflict", func(c *config.Config) { c.Backends[0].Port = c.Balancer.Port }, "already used"},
		{"backend port conflict", func(c *config.Config) { c.Backends[1].Port = c.Backends[0].Port }, "already used"},
		{"zero workers", func(c *config.Config) { c.Backends[0].Workers = 0 }, "workers"},
		{"negative service time", func(c *config.Config) { c.Backends[0].ServiceTimeMS = -1 }, "service_time_ms"},
		{"non-finite service time", func(c *config.Config) { c.Backends[0].ServiceTimeMS = math.NaN() }, "service_time_ms"},
		{"negative queue capacity", func(c *config.Config) { c.Backends[0].QueueCapacity = -1 }, "queue_capacity"},
		{"zero RPS", func(c *config.Config) { c.Load.RateRPS = 0 }, "rate_rps"},
		{"infinite RPS", func(c *config.Config) { c.Load.RateRPS = math.Inf(1) }, "rate_rps"},
		{"negative warmup", func(c *config.Config) { c.Load.WarmupSec = -1 }, "warmup_sec"},
		{"zero duration", func(c *config.Config) { c.Load.DurationSec = 0 }, "duration_sec"},
		{"zero timeout", func(c *config.Config) { c.Load.TimeoutMS = 0 }, "timeout_ms"},
		{"zero concurrency limit", func(c *config.Config) { c.Load.MaxInFlight = 0 }, "max_in_flight"},
		{"unknown arrival distribution", func(c *config.Config) { c.Load.ArrivalDistribution = "random" }, "arrival_distribution"},
		{"unknown service distribution", func(c *config.Config) { c.Load.ServiceDistribution = "random" }, "service_distribution"},
		{"negative long ratio", func(c *config.Config) { c.Load.LongRequestRatio = -0.1 }, "long_request_ratio"},
		{"excessive long ratio", func(c *config.Config) { c.Load.LongRequestRatio = 1.1 }, "long_request_ratio"},
		{"invalid long multiplier", func(c *config.Config) { c.Load.LongRequestMultiplier = 1 }, "long_request_multiplier"},
		{"event outside measurement", func(c *config.Config) {
			c.Load.RateChanges = []config.RateChange{{AtSec: c.Load.DurationSec, RateRPS: 200}}
		}, "at_sec"},
		{"unordered rate changes", func(c *config.Config) {
			c.Load.RateChanges = []config.RateChange{{AtSec: 20, RateRPS: 200}, {AtSec: 10, RateRPS: 100}}
		}, "strictly increasing"},
		{"invalid rate change", func(c *config.Config) {
			c.Load.RateChanges = []config.RateChange{{AtSec: 10, RateRPS: -1}}
		}, "rate_rps"},
		{"invalid slowdown", func(c *config.Config) {
			c.Backends[0].Slowdowns = []config.Slowdown{{AtSec: 10, Factor: 0.5}}
		}, "factor"},
		{"duplicate slowdown time", func(c *config.Config) {
			c.Backends[0].Slowdowns = []config.Slowdown{{AtSec: 10, Factor: 2}, {AtSec: 10, Factor: 1}}
		}, "strictly increasing"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig(t)
			tt.change(&cfg)

			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Validate() = %v; want error containing %q", err, tt.want)
			}
		})
	}
}

func TestValidateBoundaryValues(t *testing.T) {
	cfg := validConfig(t)
	cfg.Backends = cfg.Backends[:1]
	cfg.Backends[0].QueueCapacity = 0
	cfg.Backends[0].Port = 65535
	cfg.Backends[0].Slowdowns = []config.Slowdown{{AtSec: 0, Factor: 5}, {AtSec: 30, Factor: 1}}
	cfg.Load.WarmupSec = 0
	cfg.Load.LongRequestRatio = 0
	cfg.Load.LongRequestMultiplier = 1
	cfg.Load.ArrivalDistribution = config.ArrivalFixed
	cfg.Load.ServiceDistribution = config.ServiceFixed
	cfg.Load.RateChanges = []config.RateChange{{AtSec: 0, RateRPS: 200}, {AtSec: 59, RateRPS: 100}}
	cfg.Seed = 0

	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid boundary configuration: %v", err)
	}
}

func TestDecode(t *testing.T) {
	cfg := validConfig(t)
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}

	valid := string(data)

	tests := []struct {
		name  string
		input string
		want  string
	}{
		{"empty", "", "decode JSON"},
		{"malformed", "{", "decode JSON"},
		{"unknown field", strings.Replace(valid, "{", `{"unexpected":1,`, 1), "unknown field"},
		{"unknown nested field", strings.Replace(valid, `"balancer":{`, `"balancer":{"unexpected":1,`, 1), "unknown field"},
		{"invalid field type", strings.Replace(valid, `"port":`, `"port":true,"invalid_port":`, 1), "decode JSON"},
		{"second JSON value", valid + " {}", "exactly one JSON"},
		{"trailing garbage", valid + " broken", "trailing data"},
		{"null", "null", "validate config"},
		{"missing required values", "{}", "validate config"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := config.Decode(strings.NewReader(tt.input))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Decode() = %v; want error containing %q", err, tt.want)
			}
		})
	}

	decoded, err := config.Decode(strings.NewReader(valid + "\n"))
	if err != nil || decoded.ExperimentID != cfg.ExperimentID {
		t.Fatalf("valid JSON did not decode: %+v, %v", decoded, err)
	}
}

func TestLoadFileMissing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.json")
	_, err := config.LoadFile(path)
	if err == nil || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected file-not-found error, got %v", err)
	}
}

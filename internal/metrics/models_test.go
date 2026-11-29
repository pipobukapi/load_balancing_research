package metrics_test

import (
	"encoding/json"
	"testing"

	"load-balancing-research/internal/metrics"
)

func TestUnavailableMeasurement(t *testing.T) {
	record := metrics.RequestRecord{
		RequestID: "req-1",
		ErrorType: metrics.ErrorGeneratorDropped,
	}

	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}

	var fields map[string]any
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}

	for _, key := range []string{"started_at", "finished_at", "latency_ms", "status_code"} {
		value, exists := fields[key]
		if !exists || value != nil {
			t.Errorf("%s = %v; want a JSON null", key, value)
		}
	}

	if fields["error_type"] != "generator_dropped" || fields["success"] != false {
		t.Fatalf("unexpected dropped request record: %v", fields)
	}
}

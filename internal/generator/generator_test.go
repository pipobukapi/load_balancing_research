package generator

import (
	"context"
	"encoding/json"
	"load-balancing-research/internal/config"
	"load-balancing-research/internal/metrics"
	"load-balancing-research/internal/model"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestOpenLoopDropsAndDrain(t *testing.T) {
	cfg, err := config.LoadFile("../../configs/baseline.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Load.WarmupSec = 0
	cfg.Load.DurationSec = 1
	cfg.Load.RateRPS = 20
	cfg.Load.ArrivalDistribution = config.ArrivalFixed
	cfg.Load.MaxInFlight = 1
	cfg.Load.LongRequestRatio = 1
	cfg.Load.TimeoutMS = 2000
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req model.ProcessRequest
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			w.WriteHeader(400)
			return
		}
		time.Sleep(180 * time.Millisecond)
		zero := 0.0
		json.NewEncoder(w).Encode(model.ProcessResponse{RequestID: req.RequestID, ServerID: "b", Status: model.ResponseSuccess, QueueTimeMS: &zero, ServiceTimeMS: &zero})
	}))
	defer server.Close()
	var records []metrics.RequestRecord
	err = Run(context.Background(), Options{Config: cfg, Algorithm: config.RoundRobin, RunID: "test", Seed: 42, URL: server.URL}, func(r metrics.RequestRecord) { records = append(records, r) })
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 19 {
		t.Fatalf("records=%d", len(records))
	}
	drops, success := 0, 0
	for _, r := range records {
		if r.RequestType != model.RequestLong || r.Phase != metrics.PhaseMeasurement {
			t.Fatal(r)
		}
		if r.ErrorType == metrics.ErrorGeneratorDropped {
			drops++
			if r.StartedAt != nil || r.LatencyMS != nil {
				t.Fatal(r)
			}
		} else if r.Success {
			success++
			if r.FinishedAt == nil || r.LatencyMS == nil {
				t.Fatal(r)
			}
		} else {
			t.Fatal(r)
		}
	}
	if drops == 0 || success == 0 {
		t.Fatalf("drops=%d success=%d", drops, success)
	}
}
func TestSendErrors(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   metrics.ErrorType
	}{{503, `{"error_type":"queue_full"}`, metrics.ErrorQueueFull}, {504, `{}`, metrics.ErrorTimeout}, {200, `{}`, metrics.ErrorInvalidResponse}} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(tc.status); w.Write([]byte(tc.body)) }))
		result := send(context.Background(), s.Client(), s.URL, metrics.RequestRecord{RequestID: "r", RequestType: model.RequestShort})
		s.Close()
		if result.ErrorType != tc.want || result.Success {
			t.Fatal(result)
		}
	}
}
func TestCanceledWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if waitUntil(ctx, time.Now().Add(time.Hour)) != context.Canceled {
		t.Fatal("expected cancellation")
	}
}

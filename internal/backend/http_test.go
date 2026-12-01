package backend

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"load-balancing-research/internal/config"
	"load-balancing-research/internal/metrics"
	"load-balancing-research/internal/model"
)

func perform(handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	handler.ServeHTTP(response, request)
	return response
}

func TestProcessHTTP(t *testing.T) {
	s := newTestBackend(t, 2, 1, 2, config.ServiceFixed)
	response := perform(s.Handler(), http.MethodPost, "/process", `{"request_id":"r1","request_type":"short"}`)
	if response.Code != http.StatusOK || response.Header().Get("X-Backend-ID") != "test-backend" {
		t.Fatalf("unexpected response: %d %s", response.Code, response.Body)
	}

	var result model.ProcessResponse
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Status != model.ResponseSuccess || result.RequestID != "r1" ||
		result.QueueTimeMS == nil || *result.QueueTimeMS < 0 ||
		result.ServiceTimeMS == nil || *result.ServiceTimeMS < 2 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if snapshot := s.Snapshot(); snapshot.CompletedTotal != 1 || snapshot.ActiveRequests != 0 {
		t.Fatalf("unexpected counters: %+v", snapshot)
	}
}

func TestInvalidRequestsHTTP(t *testing.T) {
	s := newTestBackend(t, 1, 0, 10, config.ServiceFixed)
	handler := s.Handler()
	for _, body := range []string{
		"", "{", "null", "{}",
		`{"request_id":"r1","request_type":"unsupported"}`,
		`{"request_id":"r1","request_type":"short","unknown":1}`,
		`{"request_id":"r1","request_type":"short"} {}`,
	} {
		response := perform(handler, http.MethodPost, "/process", body)
		if response.Code != http.StatusBadRequest {
			t.Errorf("body %q: status = %d", body, response.Code)
		}
	}

	large := `{"request_id":"` + strings.Repeat("x", maxBodyBytes) + `","request_type":"short"}`
	if response := perform(handler, http.MethodPost, "/process", large); response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status = %d", response.Code)
	}
	if response := perform(handler, http.MethodGet, "/process", ""); response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("unsupported method status = %d", response.Code)
	}
	if snapshot := s.Snapshot(); snapshot.ActiveRequests != 0 || snapshot.CompletedTotal != 0 {
		t.Fatalf("invalid requests entered the worker pool: %+v", snapshot)
	}
}

func TestQueueOverflowHTTP(t *testing.T) {
	s := newTestBackend(t, 1, 0, 10, config.ServiceFixed)
	if err := s.acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.release(true)

	response := perform(s.Handler(), http.MethodPost, "/process", `{"request_id":"r2","request_type":"short"}`)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", response.Code)
	}
	var result model.ProcessResponse
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.ErrorType != string(metrics.ErrorQueueFull) || result.QueueTimeMS != nil {
		t.Fatalf("unexpected rejection: %+v", result)
	}
	if s.Snapshot().RejectedTotal != 1 {
		t.Fatal("rejection counter not updated")
	}
}

func TestProcessingCancellationHTTP(t *testing.T) {
	s := newTestBackend(t, 1, 0, 10000, config.ServiceFixed)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	request := httptest.NewRequest(http.MethodPost, "/process", strings.NewReader(`{"request_id":"r3","request_type":"short"}`)).WithContext(ctx)
	response := httptest.NewRecorder()
	finished := make(chan struct{})
	go func() {
		s.Handler().ServeHTTP(response, request)
		close(finished)
	}()

	waitForState(t, s, 1, 0)
	cancel()
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("canceled service did not return")
	}
	if response.Code != http.StatusRequestTimeout {
		t.Fatalf("canceled response status = %d", response.Code)
	}
	waitForState(t, s, 0, 0)
	if snapshot := s.Snapshot(); snapshot.CanceledTotal != 1 || snapshot.CompletedTotal != 0 {
		t.Fatalf("unexpected counters: %+v", snapshot)
	}
}

func TestHealthMetricsAndSlowdownHTTP(t *testing.T) {
	s := newTestBackend(t, 1, 0, 10, config.ServiceFixed)
	handler := s.Handler()

	if response := perform(handler, http.MethodGet, "/health", ""); response.Code != http.StatusOK {
		t.Fatalf("health status = %d", response.Code)
	}
	if response := perform(handler, http.MethodPost, "/control/slowdown", `{"factor":4}`); response.Code != http.StatusOK {
		t.Fatalf("slowdown status = %d", response.Code)
	}
	response := perform(handler, http.MethodGet, "/metrics", "")
	var snapshot metrics.ServerSnapshot
	if err := json.Unmarshal(response.Body.Bytes(), &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.ServiceTimeMS != 40 || snapshot.BackendID != "test-backend" {
		t.Fatalf("unexpected metrics: %+v", snapshot)
	}
	if response := perform(handler, http.MethodPost, "/control/slowdown", `{"factor":0}`); response.Code != http.StatusBadRequest {
		t.Fatalf("invalid slowdown status = %d", response.Code)
	}
}

func TestWaitForServiceCanceledBeforeStart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := waitForService(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
}

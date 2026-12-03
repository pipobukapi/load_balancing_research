package balancer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"load-balancing-research/internal/algorithm"
	"load-balancing-research/internal/backend"
	"load-balancing-research/internal/config"
	"load-balancing-research/internal/metrics"
	"load-balancing-research/internal/model"
)

func upstreamSettings(t *testing.T, id string, upstream *httptest.Server) config.Backend {
	t.Helper()
	address, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(address.Port())
	if err != nil {
		t.Fatal(err)
	}
	return config.Backend{ID: id, Port: port}
}

func testBalancer(t *testing.T, backends []config.Backend, selector algorithm.Selector, timeout time.Duration) *Server {
	t.Helper()
	s, err := New(backends, selector, timeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.CloseIdleConnections)
	return s
}

func send(handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	handler.ServeHTTP(response, request)
	return response
}

func assertCounters(t *testing.T, s *Server, assigned, finished, inFlight int64) {
	t.Helper()
	first := s.Snapshot().Backends[0]
	if first.AssignedTotal != assigned || first.FinishedTotal != finished || first.InFlight != inFlight {
		t.Fatalf("unexpected counters: %+v", first)
	}
}

func waitDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for request")
	}
}

func TestProxyRealBackend(t *testing.T) {
	service, err := backend.New(config.Backend{
		ID:            "one",
		Workers:       2,
		QueueCapacity: 1,
		ServiceTimeMS: 2,
	}, config.Load{
		ServiceDistribution:   config.ServiceFixed,
		LongRequestMultiplier: 5,
	}, 42)
	if err != nil {
		t.Fatal(err)
	}

	upstream := httptest.NewServer(service.Handler())
	defer upstream.Close()

	s := testBalancer(t, []config.Backend{upstreamSettings(t, "one", upstream)}, algorithm.First{}, time.Second)
	response := send(s.Handler(), http.MethodPost, "/process", `{"request_id":"r1","request_type":"short"}`)

	var result model.ProcessResponse
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || response.Header().Get(backendIDHeader) != "one" ||
		result.RequestID != "r1" || result.Status != model.ResponseSuccess || result.ServiceTimeMS == nil {
		t.Fatalf("unexpected upstream response: %d %s", response.Code, response.Body)
	}
	assertCounters(t, s, 1, 1, 0)
	if service.Snapshot().CompletedTotal != 1 {
		t.Fatal("backend did not process the request")
	}
}

func TestProxyPreservesRequestAndUpstreamError(t *testing.T) {
	var calls atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Method != http.MethodPost || r.URL.Path != "/process" ||
			r.URL.RawQuery != "test=1" || string(body) != "payload" ||
			r.Header.Get("Content-Type") != "application/json" {
			t.Error("proxy did not preserve request")
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(backendIDHeader, "incorrect")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"status":"error","error_type":"queue_full"}`)
	}))
	defer upstream.Close()

	var otherCalls atomic.Int64
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		otherCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer other.Close()

	s := testBalancer(t, []config.Backend{
		upstreamSettings(t, "one", upstream),
		upstreamSettings(t, "two", other),
	}, algorithm.First{}, time.Second)

	response := send(s.Handler(), http.MethodPost, "/process?test=1", "payload")
	if response.Code != http.StatusServiceUnavailable ||
		response.Body.String() != `{"status":"error","error_type":"queue_full"}` ||
		response.Header().Get(backendIDHeader) != "one" {
		t.Fatalf("upstream error changed: %d %s", response.Code, response.Body)
	}
	if calls.Load() != 1 || otherCalls.Load() != 0 {
		t.Fatal("unexpected retry or fallback")
	}
	assertCounters(t, s, 1, 1, 0)
}

func TestProxyTimeout(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	}))
	defer upstream.Close()

	s := testBalancer(t, []config.Backend{upstreamSettings(t, "one", upstream)}, algorithm.First{}, 100*time.Millisecond)
	response := send(s.Handler(), http.MethodPost, "/process", "{}")
	if response.Code != http.StatusGatewayTimeout ||
		!strings.Contains(response.Body.String(), `"error_type":"timeout"`) ||
		response.Header().Get(backendIDHeader) != "one" {
		t.Fatalf("unexpected timeout: %d %s", response.Code, response.Body)
	}
	assertCounters(t, s, 1, 1, 0)
}

func TestProxyCancellationReleasesReservation(t *testing.T) {
	entered := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(entered)
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer upstream.Close()

	s := testBalancer(t, []config.Backend{upstreamSettings(t, "one", upstream)}, algorithm.First{}, 4*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	request := httptest.NewRequest(http.MethodPost, "/process", strings.NewReader("{}")).WithContext(ctx)
	response := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Handler().ServeHTTP(response, request)
	}()

	waitDone(t, entered)
	assertCounters(t, s, 1, 0, 1)
	cancel()
	waitDone(t, done)

	if response.Code != http.StatusRequestTimeout ||
		!strings.Contains(response.Body.String(), `"error_type":"canceled"`) {
		t.Fatalf("unexpected cancellation: %d %s", response.Code, response.Body)
	}
	assertCounters(t, s, 1, 1, 0)
}

func TestProxyUnavailableUpstream(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	settings := upstreamSettings(t, "one", upstream)
	upstream.Close()

	s := testBalancer(t, []config.Backend{settings}, algorithm.First{}, time.Second)
	response := send(s.Handler(), http.MethodPost, "/process", "{}")
	if response.Code != http.StatusBadGateway ||
		!strings.Contains(response.Body.String(), `"error_type":"transport"`) {
		t.Fatalf("unexpected transport error: %d %s", response.Code, response.Body)
	}
	assertCounters(t, s, 1, 1, 0)
}

func TestProxySelectionFailure(t *testing.T) {
	s := testBalancer(t, testSettings(), badSelector{err: errors.New("selection failed")}, time.Second)
	response := send(s.Handler(), http.MethodPost, "/process", "{}")
	if response.Code != http.StatusServiceUnavailable ||
		!strings.Contains(response.Body.String(), `"error_type":"no_backend"`) {
		t.Fatalf("unexpected selection error: %d %s", response.Code, response.Body)
	}
	assertCounters(t, s, 0, 0, 0)
}

func TestProxyHealthAndMetricsAreLocal(t *testing.T) {
	s := testBalancer(t, testSettings(), algorithm.First{}, time.Second)
	handler := s.Handler()
	if response := send(handler, http.MethodGet, "/health", ""); response.Code != http.StatusOK {
		t.Fatalf("unexpected health code: %d", response.Code)
	}
	response := send(handler, http.MethodGet, "/metrics", "")
	var snapshot metrics.BalancerSnapshot
	if err := json.Unmarshal(response.Body.Bytes(), &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Algorithm != "first_backend" || len(snapshot.Backends) != 2 {
		t.Fatalf("unexpected snapshot: %+v", snapshot)
	}
	if response := send(handler, http.MethodPost, "/control/slowdown", "{}"); response.Code != http.StatusNotFound {
		t.Fatalf("backend control endpoint must not be proxied, got %d", response.Code)
	}
	assertCounters(t, s, 0, 0, 0)
}

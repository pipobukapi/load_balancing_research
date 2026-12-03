package balancer

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httputil"
	"time"

	"load-balancing-research/internal/algorithm"
	"load-balancing-research/internal/config"
	"load-balancing-research/internal/metrics"
	"load-balancing-research/internal/model"
)

const backendIDHeader = "X-Backend-ID"

// Server forwards work to the selected backend using a shared HTTP transport.
type Server struct {
	registry  *registry
	transport *http.Transport
	timeout   time.Duration
}

// New creates a balancer. Backends run on localhost; the experiment runner
// will start and check their readiness before driving load.
func New(backends []config.Backend, selector algorithm.Selector, timeout time.Duration) (*Server, error) {
	if timeout <= 0 {
		return nil, errors.New("request timeout must be positive")
	}

	reg, err := newRegistry(backends, selector)
	if err != nil {
		return nil, err
	}

	transport := &http.Transport{
		// Do not use environment proxy settings for loopback requests.
		DialContext: (&net.Dialer{
			Timeout:   timeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConnsPerHost: 128,
		IdleConnTimeout:     30 * time.Second,
		DisableCompression:  true,
	}

	s := &Server{
		registry:  reg,
		transport: transport,
		timeout:   timeout,
	}

	for _, entry := range reg.entries {
		entry.proxy = s.newProxy(entry)
	}
	return s, nil
}

func (s *Server) newProxy(entry *backendEntry) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Transport: s.transport,
		Rewrite: func(request *httputil.ProxyRequest) {
			request.SetURL(entry.target)
			request.SetXForwarded()
			request.Out.Header.Del(backendIDHeader)
			// Requests are not declared idempotent and must not be retried
			// by the HTTP transport on that basis.
			request.Out.Header.Del("Idempotency-Key")
			request.Out.Header.Del("X-Idempotency-Key")
		},
		ModifyResponse: func(response *http.Response) error {
			response.Header.Set(backendIDHeader, entry.id)
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			status, kind := proxyError(r.Context(), err)
			writeError(w, status, entry.id, kind)
		},
	}
}

// Handler exposes the data endpoint and local health/metrics endpoints.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /process", s.handleProcess)
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	return mux
}

func (s *Server) handleProcess(w http.ResponseWriter, r *http.Request) {
	// This deadline covers selection, connection, upstream work and response
	// transfer. An existing, earlier downstream deadline is preserved.
	ctx, cancel := context.WithTimeout(r.Context(), s.timeout)
	defer cancel()

	if err := ctx.Err(); err != nil {
		status, kind := proxyError(ctx, err)
		writeError(w, status, "", kind)
		return
	}

	entry, err := s.registry.reserve()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "", metrics.ErrorNoBackend)
		return
	}

	defer s.registry.release(entry)
	entry.proxy.ServeHTTP(w, r.WithContext(ctx))
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":    "ok",
		"algorithm": s.registry.algorithm,
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.Snapshot())
}

// Snapshot returns a consistent snapshot of routing counters.
func (s *Server) Snapshot() metrics.BalancerSnapshot {
	return s.registry.snapshot()
}

// CloseIdleConnections releases unused upstream connections on shutdown.
func (s *Server) CloseIdleConnections() {
	s.transport.CloseIdleConnections()
}

func proxyError(ctx context.Context, err error) (int, metrics.ErrorType) {
	var netErr net.Error
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded),
		errors.Is(err, context.DeadlineExceeded),
		errors.As(err, &netErr) && netErr.Timeout():
		return http.StatusGatewayTimeout, metrics.ErrorTimeout
	case errors.Is(ctx.Err(), context.Canceled), errors.Is(err, context.Canceled):
		return http.StatusRequestTimeout, metrics.ErrorCanceled
	default:
		return http.StatusBadGateway, metrics.ErrorTransport
	}
}

func writeError(w http.ResponseWriter, status int, backendID string, kind metrics.ErrorType) {
	if backendID != "" {
		w.Header().Set(backendIDHeader, backendID)
	}
	writeJSON(w, status, model.ProcessResponse{
		ServerID:  backendID,
		Status:    model.ResponseError,
		ErrorType: string(kind),
	})
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}

package backend

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"load-balancing-research/internal/metrics"
	"load-balancing-research/internal/model"
)

const maxBodyBytes = 4096

func (s *Server) handleProcess(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Backend-ID", s.id)

	var req model.ProcessRequest
	if err := decodeBody(w, r, &req); err != nil {
		s.writeProcessError(w, decodeStatus(err), "", "invalid_request")
		return
	}
	if strings.TrimSpace(req.RequestID) == "" || len(req.RequestID) > 256 ||
		(req.RequestType != model.RequestShort && req.RequestType != model.RequestLong) {
		s.writeProcessError(w, http.StatusBadRequest, req.RequestID, "invalid_request")
		return
	}

	arrived := time.Now()
	if err := s.acquire(r.Context()); err != nil {
		if errors.Is(err, errQueueFull) {
			s.writeProcessError(w, http.StatusServiceUnavailable, req.RequestID, string(metrics.ErrorQueueFull))
		} else {
			s.writeProcessError(w, http.StatusRequestTimeout, req.RequestID, string(metrics.ErrorCanceled))
		}
		return
	}

	released := false
	defer func() {
		if !released {
			s.release(false)
		}
	}()

	started := time.Now()
	queueMS := milliseconds(started.Sub(arrived))
	if err := waitForService(r.Context(), s.serviceDuration(req)); err != nil {
		s.release(false)
		released = true
		s.writeProcessError(w, http.StatusRequestTimeout, req.RequestID, string(metrics.ErrorCanceled))
		return
	}
	serviceMS := milliseconds(time.Since(started))
	s.release(true)
	released = true

	writeJSON(w, http.StatusOK, model.ProcessResponse{
		RequestID:     req.RequestID,
		ServerID:      s.id,
		QueueTimeMS:   &queueMS,
		ServiceTimeMS: &serviceMS,
		Status:        model.ResponseSuccess,
	})
}

func (s *Server) writeProcessError(w http.ResponseWriter, status int, id, kind string) {
	writeJSON(w, status, model.ProcessResponse{
		RequestID: id,
		ServerID:  s.id,
		Status:    model.ResponseError,
		ErrorType: kind,
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":    "ok",
		"server_id": s.id,
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.Snapshot())
}

func (s *Server) handleSlowdown(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Factor float64 `json:"factor"`
	}

	if err := decodeBody(w, r, &req); err != nil {
		writeJSON(w, decodeStatus(err), map[string]string{"error": "invalid_request"})
		return
	}
	if err := s.SetSlowdown(req.Factor); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, s.Snapshot())
}

func decodeBody(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return err
	}

	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err != nil {
			return err
		}
		return errors.New("expected exactly one JSON value")
	}
	return nil
}

func decodeStatus(err error) int {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return http.StatusRequestEntityTooLarge
	}
	return http.StatusBadRequest
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	// All response values are JSON-compatible. A disconnected client may cause
	// a write error; the simulated work has already completed or been canceled.
	_ = json.NewEncoder(w).Encode(value)
}

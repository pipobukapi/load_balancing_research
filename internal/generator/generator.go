package generator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"load-balancing-research/internal/config"
	"load-balancing-research/internal/metrics"
	"load-balancing-research/internal/model"
)

// Sink is called serially; it must return promptly and be safe to use until Run returns.
type Sink func(metrics.RequestRecord)

type Options struct {
	Config    config.Config
	Algorithm config.Algorithm
	RunID     string
	Seed      int64
	URL       string
	OnStart   func(time.Time)
}

// Run schedules arrivals independently of request completion and drains admitted requests.
func Run(ctx context.Context, opt Options, sink Sink) error {
	if err := opt.Config.Validate(); err != nil {
		return err
	}
	if sink == nil || opt.RunID == "" || opt.URL == "" {
		return errors.New("sink, run ID and URL are required")
	}
	l := opt.Config.Load
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = l.MaxInFlight
	transport.MaxIdleConnsPerHost = l.MaxInFlight
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: time.Duration(l.TimeoutMS) * time.Millisecond, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	slots := make(chan struct{}, l.MaxInFlight)
	var wg sync.WaitGroup
	var mu sync.Mutex
	emit := func(r metrics.RequestRecord) { mu.Lock(); defer mu.Unlock(); sink(r) }
	defer wg.Wait()
	start := time.Now()
	if opt.OnStart != nil {
		opt.OnStart(start)
	}
	warm := time.Duration(l.WarmupSec) * time.Second
	end := warm + time.Duration(l.DurationSec)*time.Second
	arrivals := rand.New(rand.NewSource(opt.Seed))
	types := rand.New(rand.NewSource(opt.Seed ^ 0x5deece66d))
	// Each rate segment starts a fresh arrival process at its boundary.
	type segment struct {
		from, to time.Duration
		rate     float64
		phase    metrics.Phase
	}
	segments := []segment{}
	if warm > 0 {
		segments = append(segments, segment{0, warm, l.RateRPS, metrics.PhaseWarmup})
	}
	from, rate := warm, l.RateRPS
	for _, change := range l.RateChanges {
		at := warm + time.Duration(change.AtSec)*time.Second
		if at > from {
			segments = append(segments, segment{from, at, rate, metrics.PhaseMeasurement})
		}
		from, rate = at, change.RateRPS
	}
	segments = append(segments, segment{from, end, rate, metrics.PhaseMeasurement})
	var seq int64
	for _, s := range segments {
		// Floating-point seconds avoid accumulating integer rounding at each arrival.
		for offset := 0.0; ; {
			interval := 1 / s.rate
			if l.ArrivalDistribution == config.ArrivalPoisson {
				interval = arrivals.ExpFloat64() / s.rate
			}
			next := offset + interval
			if next >= (s.to - s.from).Seconds() {
				break
			}
			if next <= offset || interval < 1e-9 {
				return errors.New("arrival interval below clock resolution")
			}
			offset = next
			scheduled := start.Add(s.from + time.Duration(offset*float64(time.Second)))
			if err := waitUntil(ctx, scheduled); err != nil {
				return err
			}
			seq++
			kind := model.RequestShort
			if types.Float64() < l.LongRequestRatio {
				kind = model.RequestLong
			}
			r := metrics.RequestRecord{ExperimentID: opt.Config.ExperimentID, RunID: opt.RunID, RequestID: fmt.Sprintf("%s-%d", opt.RunID, seq), Algorithm: opt.Algorithm, RequestType: kind, ScheduledAt: scheduled, Phase: s.phase}
			select {
			case slots <- struct{}{}:
				wg.Add(1)
				go func(r metrics.RequestRecord) {
					defer wg.Done()
					defer func() { <-slots }()
					emit(send(ctx, client, opt.URL, r))
				}(r)
			default:
				r.ErrorType = metrics.ErrorGeneratorDropped
				emit(r)
			}
		}
	}
	return waitUntil(ctx, start.Add(end))
}

func waitUntil(ctx context.Context, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t := time.NewTimer(time.Until(at))
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return ctx.Err()
	}
}

func send(ctx context.Context, client *http.Client, url string, r metrics.RequestRecord) (out metrics.RequestRecord) {
	out = r
	started := time.Now()
	out.StartedAt = &started
	defer func() {
		finished := time.Now()
		out.FinishedAt = &finished
		latency := float64(finished.Sub(r.ScheduledAt)) / float64(time.Millisecond)
		out.LatencyMS = &latency
	}()
	body, _ := json.Marshal(model.ProcessRequest{RequestID: r.RequestID, RequestType: r.RequestType})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		out.ErrorDetail = err.Error()
		out.ErrorType = metrics.ErrorTransport
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		out.ErrorDetail = err.Error()
		out.ErrorType = classify(ctx, err)
		return
	}
	defer resp.Body.Close()
	out.StatusCode = &resp.StatusCode
	out.BackendID = resp.Header.Get("X-Backend-ID")
	data, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	if err != nil {
		out.ErrorDetail = err.Error()
		out.ErrorType = classify(ctx, err)
		return
	}
	var result model.ProcessResponse
	valid := len(data) <= 65536 && json.Unmarshal(data, &result) == nil
	if valid && out.BackendID == "" {
		out.BackendID = result.ServerID
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		out.ErrorType = metrics.ErrorHTTP
		if resp.StatusCode == http.StatusGatewayTimeout {
			out.ErrorType = metrics.ErrorTimeout
		}
		if valid {
			switch metrics.ErrorType(result.ErrorType) {
			case metrics.ErrorQueueFull, metrics.ErrorNoBackend, metrics.ErrorTimeout, metrics.ErrorTransport, metrics.ErrorCanceled:
				out.ErrorType = metrics.ErrorType(result.ErrorType)
			}
		}
		return
	}
	if !valid || result.RequestID != r.RequestID || result.Status != model.ResponseSuccess || result.ServerID == "" || result.ServerID != out.BackendID || result.QueueTimeMS == nil || result.ServiceTimeMS == nil || *result.QueueTimeMS < 0 || *result.ServiceTimeMS < 0 {
		out.ErrorType = metrics.ErrorInvalidResponse
		return
	}
	out.QueueTimeMS = result.QueueTimeMS
	out.ServiceTimeMS = result.ServiceTimeMS
	out.Success = true
	return
}

func classify(ctx context.Context, err error) metrics.ErrorType {
	if errors.Is(err, context.DeadlineExceeded) {
		return metrics.ErrorTimeout
	}
	if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
		return metrics.ErrorCanceled
	}
	return metrics.ErrorTransport
}

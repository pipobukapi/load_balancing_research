package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"load-balancing-research/internal/config"
	"load-balancing-research/internal/generator"
	"load-balancing-research/internal/metrics"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func get(ctx context.Context, c *http.Client, url string, v any) error {
	req, e := http.NewRequestWithContext(ctx, "GET", url, nil)
	if e != nil {
		return e
	}
	r, e := c.Do(req)
	if e != nil {
		return e
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		return fmt.Errorf("%s: HTTP %d", url, r.StatusCode)
	}
	return json.NewDecoder(r.Body).Decode(v)
}
func base(port int) string { return fmt.Sprintf("http://127.0.0.1:%d", port) }
func preflight(ctx context.Context, c *http.Client, cfg config.Config, a string) error {
	var h map[string]string
	if e := get(ctx, c, base(cfg.Balancer.Port)+"/health", &h); e != nil {
		return e
	}
	if h["status"] != "ok" || h["algorithm"] != a {
		return fmt.Errorf("balancer health/algorithm mismatch: %v", h)
	}
	for _, b := range cfg.Backends {
		h = nil
		if e := get(ctx, c, base(b.Port)+"/health", &h); e != nil {
			return e
		}
		if h["status"] != "ok" || h["server_id"] != b.ID {
			return fmt.Errorf("backend mismatch: %v", h)
		}
	}
	return nil
}
func sample(ctx context.Context, c *http.Client, cfg config.Config, a string, sw, bw *csv.Writer) error {
	for _, b := range cfg.Backends {
		var s metrics.ServerSnapshot
		if e := get(ctx, c, base(b.Port)+"/metrics", &s); e != nil {
			return e
		}
		if s.BackendID != b.ID || s.Timestamp.IsZero() {
			return fmt.Errorf("invalid backend snapshot: %s", b.ID)
		}
		if e := metrics.WriteServer(sw, s); e != nil {
			return e
		}
	}
	var s metrics.BalancerSnapshot
	if e := get(ctx, c, base(cfg.Balancer.Port)+"/metrics", &s); e != nil {
		return e
	}
	if s.Algorithm != a || s.Timestamp.IsZero() {
		return errors.New("invalid balancer snapshot")
	}
	return metrics.WriteBalancer(bw, s)
}
func run() (ret error) {
	path := flag.String("config", "configs/baseline.json", "experiment configuration")
	a := flag.String("algorithm", "round_robin", "running algorithm")
	id := flag.String("run-id", time.Now().UTC().Format("20060102T150405.000000000"), "run identifier")
	root := flag.String("output", "results/raw", "output root")
	rep := flag.Int("repetition", 1, "repetition number")
	flag.Parse()
	cfg, e := config.LoadFile(*path)
	if e != nil {
		return e
	}
	found := false
	for _, x := range cfg.Algorithms {
		if string(x) == *a {
			found = true
		}
	}
	if !found {
		return errors.New("algorithm not configured")
	}
	if !regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*(\.[A-Za-z0-9_-]+)*$`).MatchString(*id) || *rep < 1 {
		return errors.New("invalid run ID or repetition")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	c := &http.Client{Timeout: 2 * time.Second}
	defer c.CloseIdleConnections()
	if e = preflight(ctx, c, cfg, *a); e != nil {
		return fmt.Errorf("preflight: %w", e)
	}
	if e = os.MkdirAll(*root, 0755); e != nil {
		return e
	}
	dir := filepath.Join(*root, *id)
	if e = os.Mkdir(dir, 0755); e != nil {
		return e
	}
	m := metrics.RunMetadata{ExperimentID: cfg.ExperimentID, RunID: *id, Algorithm: config.Algorithm(*a), Repetition: *rep, Seed: cfg.Seed, Config: cfg, StartedAt: time.Now(), Environment: metrics.Environment{GoVersion: runtime.Version(), OS: runtime.GOOS, Architecture: runtime.GOARCH, LogicalCPUs: runtime.NumCPU()}}
	if b, e := exec.Command("git", "rev-parse", "HEAD").Output(); e == nil {
		m.Environment.GitCommit = strings.TrimSpace(string(b))
	}
	if b, e := exec.Command("git", "status", "--porcelain").Output(); e == nil {
		dirty := len(b) > 0
		m.Environment.GitDirty = &dirty
	}
	defer func() {
		m.FinishedAt = time.Now()
		m.Status = metrics.RunCompleted
		if ret != nil {
			m.Status = metrics.RunFailed
			if errors.Is(ret, context.Canceled) {
				m.Status = metrics.RunCanceled
			}
			m.Error = ret.Error()
		}
		b, e := json.MarshalIndent(m, "", "  ")
		if e == nil {
			e = os.WriteFile(filepath.Join(dir, "metadata.json"), b, 0644)
		}
		ret = errors.Join(ret, e)
	}()
	var files []*os.File
	var writers []*csv.Writer
	defer func() {
		for _, w := range writers {
			w.Flush()
			ret = errors.Join(ret, w.Error())
		}
		for _, f := range files {
			ret = errors.Join(ret, f.Close())
		}
	}()
	create := func(name string) (*os.File, error) {
		f, e := os.Create(filepath.Join(dir, name))
		if e == nil {
			files = append(files, f)
		}
		return f, e
	}
	f, e := create("requests.csv")
	if e != nil {
		return e
	}
	rw, e := metrics.RequestCSV(f)
	if e != nil {
		return e
	}
	writers = append(writers, rw)
	f, e = create("server_metrics.csv")
	if e != nil {
		return e
	}
	sw, e := metrics.ServerCSV(f)
	if e != nil {
		return e
	}
	writers = append(writers, sw)
	f, e = create("balancer_metrics.csv")
	if e != nil {
		return e
	}
	bw, e := metrics.BalancerCSV(f)
	if e != nil {
		return e
	}
	writers = append(writers, bw)
	if e = sample(ctx, c, cfg, *a, sw, bw); e != nil {
		return e
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	records := make(chan metrics.RequestRecord, 8192)
	written := make(chan error, 1)
	go func() {
		var err error
		var sent, transport int
		for r := range records {
			if r.StartedAt != nil {
				sent++
				if r.ErrorType == metrics.ErrorTransport {
					transport++
				}
			}
			if err == nil {
				err = metrics.WriteRequest(rw, r)
				if err != nil {
					cancel()
				}
			}
		}
		if err == nil && sent > 0 && sent == transport {
			err = errors.New("all sent requests failed with transport errors")
		}
		written <- err
	}()
	sampleCtx, stopSample := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-sampleCtx.Done():
				done <- nil
				return
			case <-ticker.C:
				if e := sample(sampleCtx, c, cfg, *a, sw, bw); e != nil {
					if sampleCtx.Err() != nil {
						done <- nil
					} else {
						cancel()
						done <- e
					}
					return
				}
			}
		}
	}()
	eventCtx, stopEvents := context.WithCancel(runCtx)
	defer stopEvents()
	eventDone := make(chan error, 1)
	started := false
	onStart := func(start time.Time) {
		started = true
		go func() {
			err := applySlowdowns(eventCtx, c, cfg, start)
			if err != nil && eventCtx.Err() == nil {
				cancel()
			}
			eventDone <- err
		}()
	}
	e = generator.Run(runCtx, generator.Options{Config: cfg, Algorithm: config.Algorithm(*a), RunID: *id, Seed: cfg.Seed, URL: base(cfg.Balancer.Port) + "/process", OnStart: onStart}, func(r metrics.RequestRecord) { records <- r })
	stopEvents()
	if started {
		ee := <-eventDone
		if !errors.Is(ee, context.Canceled) {
			e = errors.Join(e, ee)
		}
	}
	close(records)
	we := <-written
	stopSample()
	se := <-done
	if e == nil && we == nil && se == nil {
		se = sample(ctx, c, cfg, *a, sw, bw)
	}
	ret = errors.Join(e, we, se)
	if ret != nil {
		fmt.Fprintln(os.Stderr, "incomplete run:", dir)
	} else {
		fmt.Fprintln(os.Stderr, "run finished:", dir)
	}
	return ret
}

func applySlowdowns(ctx context.Context, c *http.Client, cfg config.Config, start time.Time) error {
	type event struct {
		port   int
		at     int
		factor float64
	}
	var events []event
	for _, b := range cfg.Backends {
		for _, s := range b.Slowdowns {
			events = append(events, event{b.Port, s.AtSec, s.Factor})
		}
	}
	sort.SliceStable(events, func(i, j int) bool { return events[i].at < events[j].at })
	for _, s := range events {
		t := time.NewTimer(time.Until(start.Add(time.Duration(cfg.Load.WarmupSec+s.at) * time.Second)))
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
		body, _ := json.Marshal(map[string]float64{"factor": s.factor})
		req, e := http.NewRequestWithContext(ctx, "POST", base(s.port)+"/control/slowdown", bytes.NewReader(body))
		if e != nil {
			return e
		}
		req.Header.Set("Content-Type", "application/json")
		r, e := c.Do(req)
		if e != nil {
			return e
		}
		r.Body.Close()
		if r.StatusCode != 200 {
			return fmt.Errorf("slowdown port %d: HTTP %d", s.port, r.StatusCode)
		}
	}
	return nil
}

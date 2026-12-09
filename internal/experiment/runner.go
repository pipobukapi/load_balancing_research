package experiment

import (
	"context"
	"encoding/json"
	"fmt"
	"load-balancing-research/internal/config"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"time"
)

type Options struct {
	ConfigPath, Output, Series string
	Repetitions                int
}

func Run(ctx context.Context, o Options) error {
	cfg, err := config.LoadFile(o.ConfigPath)
	if err != nil {
		return err
	}
	if o.Repetitions < 0 {
		return fmt.Errorf("negative repetitions")
	}
	if o.Repetitions > 0 {
		cfg.Repetitions = o.Repetitions
	}
	if o.Series == "" {
		o.Series = time.Now().UTC().Format("20060102T150405.000000000")
	}
	if filepath.Base(o.Series) != o.Series || o.Series == "." || o.Series == ".." {
		return fmt.Errorf("invalid series ID")
	}
	if err = os.MkdirAll(o.Output, 0755); err != nil {
		return err
	}
	root := filepath.Join(o.Output, o.Series)
	if err = os.Mkdir(root, 0755); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp("", "lbr-build-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	bins := map[string]string{}
	for _, name := range []string{"backend", "balancer", "generator"} {
		p := filepath.Join(tmp, name)
		if runtime.GOOS == "windows" {
			p += ".exe"
		}
		cmd := exec.CommandContext(ctx, "go", "build", "-o", p, "./cmd/"+name)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err = cmd.Run(); err != nil {
			return err
		}
		bins[name] = p
	}
	for rep := 1; rep <= cfg.Repetitions; rep++ {
		runCfg := cfg
		runCfg.Seed = cfg.Seed + int64(rep-1)
		for i := range cfg.Algorithms {
			a := cfg.Algorithms[(i+rep-1)%len(cfg.Algorithms)]
			id := fmt.Sprintf("%s-r%03d", a, rep)
			if err = one(ctx, runCfg, bins, root, id, a, rep); err != nil {
				return fmt.Errorf("%s: %w", id, err)
			}
		}
	}
	return nil
}

func one(ctx context.Context, cfg config.Config, bins map[string]string, root, id string, a config.Algorithm, rep int) error {
	ports := []int{cfg.Balancer.Port}
	for _, b := range cfg.Backends {
		ports = append(ports, b.Port)
	}
	for _, p := range ports {
		l, e := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p))
		if e != nil {
			return fmt.Errorf("port %d unavailable: %w", p, e)
		}
		l.Close()
	}
	path := filepath.Join(root, id+".config.json")
	data, e := json.MarshalIndent(cfg, "", "  ")
	if e != nil {
		return e
	}
	if e = os.WriteFile(path, data, 0644); e != nil {
		return e
	}
	log, e := os.Create(filepath.Join(root, id+".log"))
	if e != nil {
		return e
	}
	defer log.Close()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var children []*exec.Cmd
	defer func() {
		cancel()
		for i := len(children) - 1; i >= 0; i-- {
			children[i].Wait()
		}
	}()
	start := func(name string, args ...string) error {
		cmd := exec.CommandContext(runCtx, bins[name], append([]string{"-config", path}, args...)...)
		cmd.Stdout = log
		cmd.Stderr = log
		if e := cmd.Start(); e != nil {
			return e
		}
		children = append(children, cmd)
		return nil
	}
	for _, b := range cfg.Backends {
		if e = start("backend", "-id", b.ID); e != nil {
			return e
		}
		if e = ready(runCtx, b.Port, "server_id", b.ID); e != nil {
			return e
		}
	}
	if e = start("balancer", "-algorithm", string(a)); e != nil {
		return e
	}
	if e = ready(runCtx, cfg.Balancer.Port, "algorithm", string(a)); e != nil {
		return e
	}
	fmt.Println("Running", id)
	cmd := exec.CommandContext(runCtx, bins["generator"], "-config", path, "-algorithm", string(a), "-run-id", id, "-output", root, "-repetition", fmt.Sprint(rep))
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}
func ready(ctx context.Context, port int, key, value string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c := &http.Client{Timeout: 500 * time.Millisecond}
	defer c.CloseIdleConnections()
	for {
		req, _ := http.NewRequestWithContext(ctx, "GET", fmt.Sprintf("http://127.0.0.1:%d/health", port), nil)
		r, e := c.Do(req)
		if e == nil {
			var h map[string]string
			e = json.NewDecoder(r.Body).Decode(&h)
			r.Body.Close()
			if e == nil && r.StatusCode == 200 && h["status"] == "ok" && h[key] == value {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("health check port %d: %w", port, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

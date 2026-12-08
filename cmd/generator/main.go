package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"load-balancing-research/internal/config"
	"load-balancing-research/internal/generator"
	"load-balancing-research/internal/metrics"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	path := flag.String("config", "configs/baseline.json", "experiment configuration")
	algorithm := flag.String("algorithm", "round_robin", "algorithm running on balancer")
	runID := flag.String("run-id", time.Now().UTC().Format("20060102T150405.000000000"), "run identifier")
	flag.Parse()
	cfg, err := config.LoadFile(*path)
	if err != nil {
		return err
	}
	found := false
	for _, a := range cfg.Algorithms {
		if string(a) == *algorithm {
			found = true
		}
	}
	if !found {
		return fmt.Errorf("algorithm not configured: %s", *algorithm)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	enc := json.NewEncoder(os.Stdout)
	var outputErr error
	err = generator.Run(ctx, generator.Options{Config: cfg, Algorithm: config.Algorithm(*algorithm), RunID: *runID, Seed: cfg.Seed, URL: fmt.Sprintf("http://127.0.0.1:%d/process", cfg.Balancer.Port)}, func(r metrics.RequestRecord) {
		if outputErr == nil {
			outputErr = enc.Encode(r)
			if outputErr != nil {
				stop()
			}
		}
	})
	if outputErr != nil {
		return outputErr
	}
	return err
}

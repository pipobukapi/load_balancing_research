package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"load-balancing-research/internal/backend"
	"load-balancing-research/internal/config"
)

func main() {
	if err := run(); err != nil {
		slog.Error("backend stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	path := flag.String("config", "configs/baseline.json", "path to experiment configuration")
	id := flag.String("id", "", "backend ID from the configuration")
	seed := flag.Int64("seed", 0, "override the run seed")
	flag.Parse()

	if *id == "" {
		return errors.New("-id is required")
	}

	cfg, err := config.LoadFile(*path)
	if err != nil {
		return err
	}

	var selected *config.Backend
	for i := range cfg.Backends {
		if cfg.Backends[i].ID == *id {
			selected = &cfg.Backends[i]
			break
		}
	}
	if selected == nil {
		return fmt.Errorf("backend %q not found in configuration", *id)
	}

	runSeed := cfg.Seed
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "seed" {
			runSeed = *seed
		}
	})

	service, err := backend.New(*selected, cfg.Load, runSeed)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(selected.Port))
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer listener.Close()

	server := &http.Server{
		Handler:           service.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		IdleTimeout:       30 * time.Second,
		BaseContext:       func(_ net.Listener) context.Context { return ctx },
	}

	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()

	slog.Info("backend listening", "id", selected.ID, "address", address,
		"workers", selected.Workers, "queue_capacity", selected.QueueCapacity, "seed", runSeed)

	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			return fmt.Errorf("shutdown: %w", err)
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}

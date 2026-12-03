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

	"load-balancing-research/internal/algorithm"
	"load-balancing-research/internal/balancer"
	"load-balancing-research/internal/config"
)

func main() {
	if err := run(); err != nil {
		slog.Error("balancer stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	path := flag.String("config", "configs/baseline.json", "path to experiment configuration")
	name := flag.String("algorithm", "first_backend", "temporary selector: first_backend")
	flag.Parse()

	cfg, err := config.LoadFile(*path)
	if err != nil {
		return err
	}

	// Research algorithms will be registered at the next development stage.
	if *name != "first_backend" {
		return fmt.Errorf("algorithm %q is not implemented yet; use first_backend", *name)
	}
	var selector algorithm.Selector = algorithm.First{}

	service, err := balancer.New(cfg.Backends, selector, time.Duration(cfg.Load.TimeoutMS)*time.Millisecond)
	if err != nil {
		return err
	}
	defer service.CloseIdleConnections()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(cfg.Balancer.Port))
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

	slog.Info("balancer listening", "address", address,
		"algorithm", selector.Name(), "backends", len(cfg.Backends))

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

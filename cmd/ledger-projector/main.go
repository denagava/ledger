package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/denagava/ledger/internal/config"
	"github.com/denagava/ledger/internal/observability"
	"github.com/denagava/ledger/internal/outbox/kafka"
	"github.com/denagava/ledger/internal/postgres"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if !cfg.OutboxEnabled() {
		return errors.New("LEDGER_KAFKA_BROKERS is required")
	}

	log := observability.NewLogger(cfg.LogLevel, cfg.LogFormat).With("service", "projector")
	metrics := observability.NewMetrics()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := observability.SetupTracing(ctx, observability.TracingConfig{
		ServiceName: cfg.ServiceName + "-projector",
		Endpoint:    cfg.OtelEndpoint,
		SampleRatio: cfg.OtelSampleRatio,
		Logger:      log,
	})
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}
	defer func() { _ = shutdownTracing(context.Background()) }()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := pool.Ping(startup); err != nil {
		return fmt.Errorf("database unreachable: %w", err)
	}

	projector := postgres.NewProjector(pool, cfg.ConsumerName, log)
	consumer, err := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaTopic, cfg.ConsumerGroup, projector, log)
	if err != nil {
		return err
	}
	defer consumer.Close()

	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := pool.Ping(r.Context()); err != nil {
			http.Error(w, "database unreachable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	admin := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() {
		if err := admin.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
			return
		}
		serveErr <- nil
	}()

	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		consumer.Run(ctx)
	}()

	log.Info("projector started",
		"brokers", cfg.KafkaBrokers, "topic", cfg.KafkaTopic,
		"group", cfg.ConsumerGroup, "consumer", cfg.ConsumerName,
		"admin", cfg.MetricsAddr)

	select {
	case <-ctx.Done():
		log.Info("signal received, draining")
	case err := <-serveErr:
		if err != nil {
			return err
		}
	}

	shutdown, cancelShutdown := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancelShutdown()

	if err := admin.Shutdown(shutdown); err != nil {
		log.Error("admin shutdown", "error", err)
	}

	// closing the client unblocks a poll that is waiting on the broker
	consumer.Close()
	select {
	case <-consumerDone:
	case <-shutdown.Done():
		log.Warn("consumer did not stop in time")
	}

	log.Info("stopped")
	return nil
}

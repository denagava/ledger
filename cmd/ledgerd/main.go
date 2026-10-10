package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"

	ledgerv1 "github.com/denagava/ledger/api/gen/ledger/v1"
	"github.com/denagava/ledger/internal/config"
	"github.com/denagava/ledger/internal/grpcapi"
	"github.com/denagava/ledger/internal/observability"
	"github.com/denagava/ledger/internal/outbox"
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

	log := observability.NewLogger(cfg.LogLevel, cfg.LogFormat)

	strategy, err := postgres.ParseStrategy(cfg.Strategy)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("database url: %w", err)
	}
	poolCfg.MaxConns = cfg.MaxConns

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return err
	}
	defer pool.Close()

	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := pool.Ping(startup); err != nil {
		return fmt.Errorf("database unreachable: %w", err)
	}
	if err := postgres.CheckCurrencies(startup, pool); err != nil {
		return err
	}

	store := postgres.NewStore(pool, postgres.Config{
		Strategy:       strategy,
		MaxAttempts:    cfg.MaxAttempts,
		LockTimeout:    cfg.LockTimeout,
		IdempotencyTTL: cfg.IdempotencyTTL,
	}, log)

	var dispatcher *outbox.Dispatcher
	if cfg.OutboxEnabled() {
		publisher, err := kafka.NewPublisher(cfg.KafkaBrokers, cfg.KafkaTopic)
		if err != nil {
			return err
		}
		defer func() { _ = publisher.Close() }()

		if err := publisher.Ping(startup); err != nil {
			return fmt.Errorf("kafka unreachable: %w", err)
		}

		dispatcher = outbox.NewDispatcher(store, publisher, outbox.Config{
			Interval:     cfg.OutboxInterval,
			BatchSize:    cfg.OutboxBatchSize,
			MaxAttempts:  cfg.OutboxMaxAttempts,
			Retention:    cfg.OutboxRetention,
			CleanupEvery: cfg.OutboxCleanup,
		}, log)
	} else {
		log.Warn("outbox dispatcher disabled, LEDGER_KAFKA_BROKERS is empty; events accumulate in the outbox table")
	}

	grpcServer := grpc.NewServer(grpc.ChainUnaryInterceptor(observability.UnaryLogger(log)))
	ledgerv1.RegisterLedgerServiceServer(grpcServer, grpcapi.NewServer(store, log))
	reflection.Register(grpcServer)

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return err
	}

	conn, err := grpc.NewClient(dialTarget(cfg.GRPCAddr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	gateway := grpcapi.NewGatewayMux()
	if err := ledgerv1.RegisterLedgerServiceHandler(ctx, gateway, conn); err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := pool.Ping(r.Context()); err != nil {
			http.Error(w, "database unreachable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	mux.Handle("/", gateway)

	httpServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	dispatcherCtx, stopDispatcher := context.WithCancel(context.Background())
	dispatcherDone := make(chan struct{})
	if dispatcher != nil {
		go func() {
			defer close(dispatcherDone)
			dispatcher.Run(dispatcherCtx)
		}()
	} else {
		close(dispatcherDone)
	}
	defer stopDispatcher()

	serveErr := make(chan error, 2)
	go func() { serveErr <- grpcServer.Serve(lis) }()
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
			return
		}
		serveErr <- nil
	}()

	log.Info("ledgerd started",
		"grpc", cfg.GRPCAddr, "http", cfg.HTTPAddr,
		"strategy", strategy, "max_attempts", cfg.MaxAttempts,
		"outbox", cfg.OutboxEnabled(), "kafka_topic", cfg.KafkaTopic)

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

	if err := httpServer.Shutdown(shutdown); err != nil {
		log.Error("http shutdown", "error", err)
	}

	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-shutdown.Done():
		log.Warn("grpc did not drain in time, forcing stop")
		grpcServer.Stop()
	}

	// the dispatcher drains after the servers stop accepting, so events written
	// by the last requests still leave before the process exits
	stopDispatcher()
	select {
	case <-dispatcherDone:
	case <-shutdown.Done():
		log.Warn("outbox dispatcher did not stop in time")
	}

	stats := store.Stats()
	log.Info("stopped",
		"conflicted_operations", stats.ConflictedOperations,
		"retries", stats.Retries,
		"exhausted", stats.Exhausted)
	if dispatcher != nil {
		published := dispatcher.Stats()
		log.Info("outbox", "published", published.Published,
			"failures", published.Failures, "cleaned", published.Cleaned)
	}
	return nil
}

// the gateway dials the local grpc listener, and ":9090" is not a dial target
func dialTarget(addr string) string {
	if strings.HasPrefix(addr, ":") {
		return "127.0.0.1" + addr
	}
	return addr
}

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
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"

	ledgerv1 "github.com/denagava/ledger/api/gen/ledger/v1"
	"github.com/denagava/ledger/internal/config"
	"github.com/denagava/ledger/internal/grpcapi"
	"github.com/denagava/ledger/internal/janitor"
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
	metrics := observability.NewMetrics()

	strategy, err := postgres.ParseStrategy(cfg.Strategy)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := observability.SetupTracing(ctx, observability.TracingConfig{
		ServiceName: cfg.ServiceName,
		Endpoint:    cfg.OtelEndpoint,
		SampleRatio: cfg.OtelSampleRatio,
		Logger:      log,
	})
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}
	defer func() { _ = shutdownTracing(context.Background()) }()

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

	cleaner := janitor.New(store, janitor.Config{
		Interval:          cfg.JanitorInterval,
		ProcessedTTL:      cfg.ProcessedTTL,
		InProgressTimeout: cfg.InProgressTimeout,
		OutboxMaxAttempts: cfg.OutboxMaxAttempts,
	}, log)

	registerMetrics(metrics, store, dispatcher, cleaner)

	grpcServer := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.ChainUnaryInterceptor(
			metrics.UnaryInterceptor(),
			observability.UnaryLogger(log),
		),
	)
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

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", metrics.Handler())
	metricsServer := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           metricsMux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	backgroundCtx, stopBackground := context.WithCancel(context.Background())
	janitorDone := make(chan struct{})
	go func() {
		defer close(janitorDone)
		cleaner.Run(backgroundCtx)
	}()
	defer stopBackground()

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

	serveErr := make(chan error, 3)
	go func() { serveErr <- grpcServer.Serve(lis) }()
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
			return
		}
		serveErr <- nil
	}()
	go func() {
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
			return
		}
		serveErr <- nil
	}()

	log.Info("ledgerd started",
		"grpc", cfg.GRPCAddr, "http", cfg.HTTPAddr,
		"metrics", cfg.MetricsAddr,
		"strategy", strategy, "max_attempts", cfg.MaxAttempts,
		"outbox", cfg.OutboxEnabled(), "kafka_topic", cfg.KafkaTopic,
		"tracing", cfg.OtelEndpoint != "")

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
	if err := metricsServer.Shutdown(shutdown); err != nil {
		log.Error("metrics shutdown", "error", err)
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

	stopBackground()
	select {
	case <-janitorDone:
	case <-shutdown.Done():
		log.Warn("janitor did not stop in time")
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

func registerMetrics(m *observability.Metrics, store *postgres.Store, dispatcher *outbox.Dispatcher, cleaner *janitor.Janitor) {
	m.Counter("ledger_conflicted_operations_total",
		"Transfers that hit a conflict at least once.",
		func() float64 { return float64(store.Stats().ConflictedOperations) })
	m.Counter("ledger_conflict_retries_total",
		"Retries spent on conflicts.",
		func() float64 { return float64(store.Stats().Retries) })
	m.Counter("ledger_conflict_exhausted_total",
		"Transfers that ran out of retries.",
		func() float64 { return float64(store.Stats().Exhausted) })

	if dispatcher != nil {
		m.Counter("ledger_outbox_published_total", "Events published to the broker.",
			func() float64 { return float64(dispatcher.Stats().Published) })
		m.Counter("ledger_outbox_publish_failures_total", "Failed publish batches.",
			func() float64 { return float64(dispatcher.Stats().Failures) })
	}

	// these come from the janitor's last pass, not from a query per scrape
	m.Gauge("ledger_outbox_pending", "Events waiting to be published.",
		func() float64 { return float64(cleaner.Latest().OutboxPending) })
	m.Gauge("ledger_outbox_stuck", "Events past max attempts.",
		func() float64 { return float64(cleaner.Latest().OutboxStuck) })
	m.Gauge("ledger_balance_drift_rows", "Balances that disagree with the entries. Must be 0.",
		func() float64 { return float64(cleaner.Latest().DriftRows) })
	m.Gauge("ledger_imbalanced_currencies", "Currencies whose entries do not sum to zero. Must be 0.",
		func() float64 { return float64(cleaner.Latest().ImbalanceRows) })
	m.Gauge("ledger_total_balance", "Sum of every stored balance. Must be 0.",
		func() float64 { return float64(cleaner.Latest().TotalBalance) })
	m.Gauge("ledger_idempotency_keys", "Rows in the idempotency table.",
		func() float64 { return float64(cleaner.Latest().IdempotencyRows) })
	m.Gauge("ledger_processed_events", "Rows in the consumer deduplication table.",
		func() float64 { return float64(cleaner.Latest().ProcessedRows) })
}

// the gateway dials the local grpc listener, and ":9090" is not a dial target
func dialTarget(addr string) string {
	if strings.HasPrefix(addr, ":") {
		return "127.0.0.1" + addr
	}
	return addr
}

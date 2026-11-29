package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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

const startupTimeout = 10 * time.Second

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
	strategy, err := postgres.ParseStrategy(cfg.Strategy)
	if err != nil {
		return err
	}

	log := observability.NewLogger(cfg.LogLevel, cfg.LogFormat)
	metrics := observability.NewMetrics()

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

	pool, err := openPool(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()

	store := postgres.NewStore(pool, postgres.Config{
		Strategy:       strategy,
		MaxAttempts:    cfg.MaxAttempts,
		LockTimeout:    cfg.LockTimeout,
		IdempotencyTTL: cfg.IdempotencyTTL,
	}, log)

	dispatcher, closePublisher, err := newDispatcher(ctx, cfg, store, log)
	if err != nil {
		return err
	}
	defer closePublisher()

	cleaner := janitor.New(store, janitor.Config{
		Interval:          cfg.JanitorInterval,
		ProcessedTTL:      cfg.ProcessedTTL,
		InProgressTimeout: cfg.InProgressTimeout,
		OutboxMaxAttempts: cfg.OutboxMaxAttempts,
	}, log)

	registerMetrics(metrics, store, dispatcher, cleaner)

	srv, err := newServers(ctx, cfg, pool, store, metrics, log)
	if err != nil {
		return err
	}
	defer srv.close()

	janitorWorker := startWorker(cleaner.Run)
	var dispatcherWorker *worker
	if dispatcher != nil {
		dispatcherWorker = startWorker(dispatcher.Run)
	}

	serveErr := srv.serve()
	log.Info("ledgerd started",
		"grpc", cfg.GRPCAddr, "http", cfg.HTTPAddr,
		"metrics", cfg.MetricsAddr,
		"strategy", strategy, "max_attempts", cfg.MaxAttempts,
		"outbox", cfg.OutboxEnabled(), "kafka_topic", cfg.KafkaTopic,
		"tracing", cfg.OtelEndpoint != "")

	select {
	case <-ctx.Done():
		log.Info("signal received, draining")
	case err = <-serveErr:
		log.Error("server failed, draining", "error", err)
	}

	shutdown, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	srv.shutdown(shutdown, log)
	// the dispatcher drains after the servers stop accepting, so events written
	// by the last requests still leave before the process exits
	if dispatcherWorker != nil && !dispatcherWorker.stop(shutdown) {
		log.Warn("outbox dispatcher did not stop in time")
	}
	if !janitorWorker.stop(shutdown) {
		log.Warn("janitor did not stop in time")
	}

	logStats(log, store, dispatcher)
	return err
}

func openPool(ctx context.Context, cfg config.Config) (*pgxpool.Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("database url: %w", err)
	}
	poolCfg.MaxConns = cfg.MaxConns

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, err
	}

	startup, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	if err := pool.Ping(startup); err != nil {
		pool.Close()
		return nil, fmt.Errorf("database unreachable: %w", err)
	}
	if err := postgres.CheckCurrencies(startup, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// newDispatcher returns a nil dispatcher when no brokers are configured: the
// service still records events, it just does not ship them.
func newDispatcher(ctx context.Context, cfg config.Config, store *postgres.Store, log *slog.Logger) (*outbox.Dispatcher, func(), error) {
	if !cfg.OutboxEnabled() {
		log.Warn("outbox dispatcher disabled, LEDGER_KAFKA_BROKERS is empty; events accumulate in the outbox table")
		return nil, func() {}, nil
	}

	publisher, err := kafka.NewPublisher(cfg.KafkaBrokers, cfg.KafkaTopic)
	if err != nil {
		return nil, nil, err
	}
	closePublisher := func() { _ = publisher.Close() }

	startup, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	if err := publisher.Ping(startup); err != nil {
		closePublisher()
		return nil, nil, fmt.Errorf("kafka unreachable: %w", err)
	}

	dispatcher := outbox.NewDispatcher(store, publisher, outbox.Config{
		Interval:     cfg.OutboxInterval,
		BatchSize:    cfg.OutboxBatchSize,
		MaxAttempts:  cfg.OutboxMaxAttempts,
		Retention:    cfg.OutboxRetention,
		CleanupEvery: cfg.OutboxCleanup,
	}, log)
	return dispatcher, closePublisher, nil
}

type servers struct {
	grpc     *grpc.Server
	listener net.Listener
	http     *http.Server
	metrics  *http.Server
	gateway  *grpc.ClientConn
}

func newServers(
	ctx context.Context,
	cfg config.Config,
	pool *pgxpool.Pool,
	store *postgres.Store,
	metrics *observability.Metrics,
	log *slog.Logger,
) (*servers, error) {
	grpcServer := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.ChainUnaryInterceptor(
			metrics.UnaryInterceptor(),
			observability.UnaryLogger(log),
		),
	)
	ledgerv1.RegisterLedgerServiceServer(grpcServer, grpcapi.NewServer(store, log))
	reflection.Register(grpcServer)

	listener, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return nil, err
	}

	// the gateway is a client of our own grpc listener
	conn, err := grpc.NewClient(dialTarget(cfg.GRPCAddr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_ = listener.Close()
		return nil, err
	}
	gateway := grpcapi.NewGatewayMux()
	if err := ledgerv1.RegisterLedgerServiceHandler(ctx, gateway, conn); err != nil {
		_ = conn.Close()
		_ = listener.Close()
		return nil, err
	}

	api := http.NewServeMux()
	api.HandleFunc("/healthz", healthz(pool))
	api.Handle("/", gateway)

	admin := http.NewServeMux()
	admin.Handle("/metrics", metrics.Handler())

	return &servers{
		grpc:     grpcServer,
		listener: listener,
		http:     &http.Server{Addr: cfg.HTTPAddr, Handler: api, ReadHeaderTimeout: 5 * time.Second},
		metrics:  &http.Server{Addr: cfg.MetricsAddr, Handler: admin, ReadHeaderTimeout: 5 * time.Second},
		gateway:  conn,
	}, nil
}

// serve starts all three listeners. The channel receives the first error that
// stops one of them; a clean shutdown sends nothing.
func (s *servers) serve() <-chan error {
	errs := make(chan error, 3)
	go func() {
		if err := s.grpc.Serve(s.listener); err != nil {
			errs <- fmt.Errorf("grpc: %w", err)
		}
	}()
	for _, srv := range []*http.Server{s.http, s.metrics} {
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errs <- fmt.Errorf("http %s: %w", srv.Addr, err)
			}
		}()
	}
	return errs
}

func (s *servers) shutdown(ctx context.Context, log *slog.Logger) {
	if err := s.http.Shutdown(ctx); err != nil {
		log.Error("http shutdown", "error", err)
	}
	if err := s.metrics.Shutdown(ctx); err != nil {
		log.Error("metrics shutdown", "error", err)
	}

	stopped := make(chan struct{})
	go func() {
		s.grpc.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-ctx.Done():
		log.Warn("grpc did not drain in time, forcing stop")
		s.grpc.Stop()
	}
}

func (s *servers) close() { _ = s.gateway.Close() }

func healthz(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := pool.Ping(r.Context()); err != nil {
			http.Error(w, "database unreachable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}
}

// worker is a background loop that runs until stop.
type worker struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func startWorker(run func(context.Context)) *worker {
	ctx, cancel := context.WithCancel(context.Background())
	w := &worker{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(w.done)
		run(ctx)
	}()
	return w
}

// stop cancels the loop and waits for it to return, but not past the deadline.
func (w *worker) stop(deadline context.Context) bool {
	w.cancel()
	select {
	case <-w.done:
		return true
	case <-deadline.Done():
		return false
	}
}

func logStats(log *slog.Logger, store *postgres.Store, dispatcher *outbox.Dispatcher) {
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

package integration_test

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kgo"
)

// A Kafka client needs the advertised listener to match the address it dialed,
// so the broker runs on a fixed host port instead of a random one.
const brokerAddr = "localhost:29092"

var pool *pgxpool.Pool

func TestMain(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		os.Exit(m.Run())
	}

	ctx := context.Background()
	code, err := setup(ctx, m)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(code)
}

func setup(ctx context.Context, m *testing.M) (int, error) {
	db, err := tcpostgres.Run(ctx, "postgres:17-alpine",
		tcpostgres.WithDatabase("ledger"),
		tcpostgres.WithUsername("ledger"),
		tcpostgres.WithPassword("ledger"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		return 1, fmt.Errorf("start postgres: %w", err)
	}
	defer func() { _ = db.Terminate(ctx) }()

	broker, err := startBroker(ctx)
	if err != nil {
		return 1, err
	}
	defer func() { _ = broker.Terminate(ctx) }()

	dsn, err := db.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return 1, err
	}
	if err := migrate(dsn); err != nil {
		return 1, fmt.Errorf("migrate: %w", err)
	}

	pool, err = pgxpool.New(ctx, dsn)
	if err != nil {
		return 1, err
	}
	defer pool.Close()

	return m.Run(), nil
}

func startBroker(ctx context.Context) (testcontainers.Container, error) {
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "redpandadata/redpanda:v24.2.7",
			ExposedPorts: []string{"29092:29092/tcp"},
			Cmd: []string{
				"redpanda", "start",
				"--mode=dev-container",
				"--smp=1",
				"--default-log-level=warn",
				"--kafka-addr=PLAINTEXT://0.0.0.0:29092",
				"--advertise-kafka-addr=PLAINTEXT://" + brokerAddr,
			},
			WaitingFor: wait.ForListeningPort("29092/tcp").WithStartupTimeout(3 * time.Minute),
		},
		Started: true,
	})
	if err != nil {
		return nil, fmt.Errorf("start broker: %w", err)
	}

	// listening is not the same as ready to serve metadata
	if err := waitForBroker(ctx, 60*time.Second); err != nil {
		_ = container.Terminate(ctx)
		return nil, err
	}
	return container, nil
}

func waitForBroker(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		client, err := kgo.NewClient(kgo.SeedBrokers(brokerAddr))
		if err != nil {
			return err
		}
		pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		last = client.Ping(pingCtx)
		cancel()
		client.Close()
		if last == nil {
			return nil
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("broker not ready: %w", last)
}

func migrate(dsn string) error {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	goose.SetLogger(goose.NopLogger())
	if err := goose.SetDialect("postgres"); err != nil {
		return err
	}
	return goose.Up(db, "../../migrations")
}

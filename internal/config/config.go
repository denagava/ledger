package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	GRPCAddr string
	HTTPAddr string

	DatabaseURL string
	MaxConns    int32

	Strategy       string
	MaxAttempts    int
	LockTimeout    time.Duration
	IdempotencyTTL time.Duration

	KafkaBrokers      []string
	KafkaTopic        string
	OutboxInterval    time.Duration
	OutboxBatchSize   int
	OutboxMaxAttempts int
	OutboxRetention   time.Duration
	OutboxCleanup     time.Duration

	MetricsAddr     string
	OtelEndpoint    string
	OtelSampleRatio float64
	ServiceName     string

	JanitorInterval   time.Duration
	ProcessedTTL      time.Duration
	InProgressTimeout time.Duration

	ConsumerGroup string
	ConsumerName  string

	LogLevel  slog.Level
	LogFormat string

	ShutdownTimeout time.Duration
}

func Load() (Config, error) {
	cfg := Config{
		GRPCAddr:        env("LEDGER_GRPC_ADDR", ":9090"),
		HTTPAddr:        env("LEDGER_HTTP_ADDR", ":8080"),
		DatabaseURL:     env("LEDGER_DATABASE_URL", "postgres://ledger:ledger@localhost:5433/ledger?sslmode=disable"),
		Strategy:        env("LEDGER_STRATEGY", "locking"),
		LogFormat:       env("LEDGER_LOG_FORMAT", "json"),
		LogLevel:        slog.LevelInfo,
		MaxConns:        16,
		MaxAttempts:     5,
		LockTimeout:     3 * time.Second,
		IdempotencyTTL:  24 * time.Hour,
		ShutdownTimeout: 15 * time.Second,

		KafkaBrokers:      splitList(env("LEDGER_KAFKA_BROKERS", "")),
		KafkaTopic:        env("LEDGER_KAFKA_TOPIC", "ledger.events"),
		OutboxInterval:    200 * time.Millisecond,
		OutboxBatchSize:   100,
		OutboxMaxAttempts: 10,
		OutboxRetention:   48 * time.Hour,
		OutboxCleanup:     time.Hour,

		MetricsAddr:     env("LEDGER_METRICS_ADDR", ":9100"),
		OtelEndpoint:    env("LEDGER_OTEL_ENDPOINT", ""),
		OtelSampleRatio: 1,
		ServiceName:     env("LEDGER_SERVICE_NAME", "ledgerd"),

		JanitorInterval:   5 * time.Minute,
		ProcessedTTL:      7 * 24 * time.Hour,
		InProgressTimeout: 10 * time.Minute,

		ConsumerGroup: env("LEDGER_CONSUMER_GROUP", "ledger.projector"),
		ConsumerName:  env("LEDGER_CONSUMER_NAME", "turnover"),
	}

	var errs []string
	collect := func(err error) {
		if err != nil {
			errs = append(errs, err.Error())
		}
	}

	collect(envInt32("LEDGER_MAX_CONNS", &cfg.MaxConns))
	collect(envInt("LEDGER_MAX_ATTEMPTS", &cfg.MaxAttempts))
	collect(envDuration("LEDGER_LOCK_TIMEOUT", &cfg.LockTimeout))
	collect(envDuration("LEDGER_IDEMPOTENCY_TTL", &cfg.IdempotencyTTL))
	collect(envDuration("LEDGER_SHUTDOWN_TIMEOUT", &cfg.ShutdownTimeout))
	collect(envLevel("LEDGER_LOG_LEVEL", &cfg.LogLevel))
	collect(envDuration("LEDGER_OUTBOX_INTERVAL", &cfg.OutboxInterval))
	collect(envInt("LEDGER_OUTBOX_BATCH_SIZE", &cfg.OutboxBatchSize))
	collect(envInt("LEDGER_OUTBOX_MAX_ATTEMPTS", &cfg.OutboxMaxAttempts))
	collect(envDuration("LEDGER_OUTBOX_RETENTION", &cfg.OutboxRetention))
	collect(envDuration("LEDGER_OUTBOX_CLEANUP", &cfg.OutboxCleanup))
	collect(envDuration("LEDGER_JANITOR_INTERVAL", &cfg.JanitorInterval))
	collect(envDuration("LEDGER_PROCESSED_TTL", &cfg.ProcessedTTL))
	collect(envDuration("LEDGER_IN_PROGRESS_TIMEOUT", &cfg.InProgressTimeout))
	collect(envFloat("LEDGER_OTEL_SAMPLE_RATIO", &cfg.OtelSampleRatio))

	if cfg.LogFormat != "json" && cfg.LogFormat != "text" {
		errs = append(errs, fmt.Sprintf("LEDGER_LOG_FORMAT must be json or text, got %q", cfg.LogFormat))
	}
	if cfg.MaxAttempts < 1 {
		errs = append(errs, "LEDGER_MAX_ATTEMPTS must be at least 1")
	}
	if cfg.MaxConns < 1 {
		errs = append(errs, "LEDGER_MAX_CONNS must be at least 1")
	}
	if cfg.OtelSampleRatio < 0 || cfg.OtelSampleRatio > 1 {
		errs = append(errs, "LEDGER_OTEL_SAMPLE_RATIO must be between 0 and 1")
	}

	if len(errs) > 0 {
		return Config{}, fmt.Errorf("bad configuration: %s", strings.Join(errs, "; "))
	}
	return cfg, nil
}

// OutboxEnabled is false when no brokers are set: the service still records
// events, it just does not ship them.
func (c Config) OutboxEnabled() bool { return len(c.KafkaBrokers) > 0 }

func splitList(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func env(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func envInt(key string, dst *int) error {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	*dst = v
	return nil
}

func envInt32(key string, dst *int32) error {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return nil
	}
	v, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	*dst = int32(v)
	return nil
}

func envFloat(key string, dst *float64) error {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return nil
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	*dst = v
	return nil
}

func envDuration(key string, dst *time.Duration) error {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return nil
	}
	v, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	*dst = v
	return nil
}

func envLevel(key string, dst *slog.Level) error {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return nil
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(raw)); err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	*dst = level
	return nil
}

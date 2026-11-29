package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Strategy != "locking" || cfg.MaxAttempts != 5 || cfg.LockTimeout != 3*time.Second {
		t.Errorf("unexpected defaults: strategy %q, attempts %d, lock timeout %s",
			cfg.Strategy, cfg.MaxAttempts, cfg.LockTimeout)
	}
	if cfg.OutboxEnabled() {
		t.Error("outbox must be disabled without brokers")
	}
}

func TestLoadOverrides(t *testing.T) {
	t.Setenv("LEDGER_MAX_CONNS", "32")
	t.Setenv("LEDGER_LOCK_TIMEOUT", "750ms")
	t.Setenv("LEDGER_LOG_LEVEL", "warn")
	t.Setenv("LEDGER_OTEL_SAMPLE_RATIO", "0.25")
	t.Setenv("LEDGER_KAFKA_BROKERS", " a:9092, ,b:9092 ")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MaxConns != 32 {
		t.Errorf("max conns: got %d", cfg.MaxConns)
	}
	if cfg.LockTimeout != 750*time.Millisecond {
		t.Errorf("lock timeout: got %s", cfg.LockTimeout)
	}
	if cfg.LogLevel != slog.LevelWarn {
		t.Errorf("log level: got %s", cfg.LogLevel)
	}
	if cfg.OtelSampleRatio != 0.25 {
		t.Errorf("sample ratio: got %v", cfg.OtelSampleRatio)
	}
	if got := strings.Join(cfg.KafkaBrokers, ","); got != "a:9092,b:9092" {
		t.Errorf("brokers: got %q", got)
	}
}

func TestLoadReportsEveryBadValue(t *testing.T) {
	t.Setenv("LEDGER_MAX_ATTEMPTS", "many")
	t.Setenv("LEDGER_LOCK_TIMEOUT", "3")
	t.Setenv("LEDGER_LOG_FORMAT", "xml")
	t.Setenv("LEDGER_OTEL_SAMPLE_RATIO", "2")

	_, err := Load()
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{"LEDGER_MAX_ATTEMPTS", "LEDGER_LOCK_TIMEOUT", "LEDGER_LOG_FORMAT", "LEDGER_OTEL_SAMPLE_RATIO"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %s: %v", want, err)
		}
	}
}

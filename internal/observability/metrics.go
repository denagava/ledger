package observability

import (
	"context"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

type Metrics struct {
	registry *prometheus.Registry

	rpcDuration *prometheus.HistogramVec
	rpcTotal    *prometheus.CounterVec
}

func NewMetrics() *Metrics {
	registry := prometheus.NewRegistry()
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		registry: registry,
		rpcDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "ledger_rpc_duration_seconds",
			Help: "Server side RPC latency.",
			// money transfers are a few milliseconds when healthy, so the
			// interesting buckets are below 100ms
			Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
		}, []string{"method", "code"}),
		rpcTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ledger_rpc_total",
			Help: "Server side RPCs by method and gRPC code.",
		}, []string{"method", "code"}),
	}
	registry.MustRegister(m.rpcDuration, m.rpcTotal)
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// Gauge publishes a value the service already tracks elsewhere, so there is
// one source of truth instead of two counters drifting apart.
func (m *Metrics) Gauge(name, help string, read func() float64) {
	m.registry.MustRegister(prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{Name: name, Help: help}, read))
}

func (m *Metrics) Counter(name, help string, read func() float64) {
	m.registry.MustRegister(prometheus.NewCounterFunc(
		prometheus.CounterOpts{Name: name, Help: help}, read))
}

func (m *Metrics) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		res, err := handler(ctx, req)

		code := status.Code(err).String()
		m.rpcDuration.WithLabelValues(info.FullMethod, code).Observe(time.Since(start).Seconds())
		m.rpcTotal.WithLabelValues(info.FullMethod, code).Inc()
		return res, err
	}
}

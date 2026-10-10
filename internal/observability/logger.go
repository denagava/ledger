package observability

import (
	"context"
	"log/slog"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func NewLogger(level slog.Level, format string) *slog.Logger {
	opts := &slog.HandlerOptions{Level: level}
	if format == "text" {
		return slog.New(slog.NewTextHandler(os.Stdout, opts))
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, opts))
}

func UnaryLogger(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		res, err := handler(ctx, req)

		code := status.Code(err)
		attrs := []any{
			"method", info.FullMethod,
			"code", code.String(),
			"duration_ms", time.Since(start).Milliseconds(),
		}
		attrs = append(attrs, TraceAttrs(ctx)...)

		switch {
		case code == codes.OK:
			log.InfoContext(ctx, "rpc", attrs...)
		case code == codes.Internal || code == codes.Unknown:
			log.ErrorContext(ctx, "rpc", append(attrs, "error", err)...)
		default:
			log.WarnContext(ctx, "rpc", append(attrs, "error", err)...)
		}
		return res, err
	}
}

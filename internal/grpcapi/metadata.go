package grpcapi

import (
	"context"
	"net/http"
	"strings"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc/metadata"
)

const IdempotencyHeader = "idempotency-key"

// HeaderMatcher lets Idempotency-Key through the gateway. The default matcher
// drops unknown request headers.
func HeaderMatcher(key string) (string, bool) {
	if strings.EqualFold(key, IdempotencyHeader) {
		return IdempotencyHeader, true
	}
	return runtime.DefaultHeaderMatcher(key)
}

func idempotencyKey(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	for _, name := range []string{IdempotencyHeader, runtime.MetadataPrefix + IdempotencyHeader} {
		if v := md.Get(name); len(v) > 0 {
			return strings.TrimSpace(v[0])
		}
	}
	return ""
}

func IdempotencyHeaderName() string {
	return http.CanonicalHeaderKey(IdempotencyHeader)
}

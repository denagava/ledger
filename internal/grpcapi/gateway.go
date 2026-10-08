package grpcapi

import (
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/protobuf/encoding/protojson"
)

func NewGatewayMux(opts ...runtime.ServeMuxOption) *runtime.ServeMux {
	base := []runtime.ServeMuxOption{
		runtime.WithIncomingHeaderMatcher(HeaderMatcher),
		runtime.WithMarshalerOption(runtime.MIMEWildcard, &runtime.JSONPb{
			MarshalOptions: protojson.MarshalOptions{UseProtoNames: true},
			// a typo in a money field must fail, not be dropped silently
			UnmarshalOptions: protojson.UnmarshalOptions{DiscardUnknown: false},
		}),
	}
	return runtime.NewServeMux(append(base, opts...)...)
}

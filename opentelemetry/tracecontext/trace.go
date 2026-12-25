package tracecontext

import (
	"context"

	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
	"go.opentelemetry.io/otel/trace"
)

func init() {
	bridge.RegisterTraceID(func(ctx context.Context) string {
		sc := trace.SpanContextFromContext(ctx)
		if !sc.IsValid() {
			return ""
		}
		return sc.TraceID().String()
	})
}

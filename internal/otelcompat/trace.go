package otelcompat

import (
	"context"

	"go.opentelemetry.io/otel/trace"
)

func HasActiveSpan(ctx context.Context) bool {
	return trace.SpanContextFromContext(ctx).IsValid()
}

func ActiveTraceID(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return sc.TraceID().String()
}

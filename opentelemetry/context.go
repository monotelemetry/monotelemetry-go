package opentelemetry

import (
	"context"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/internal/otelcontext"
	"go.opentelemetry.io/otel/trace"
)

// SpanContextSink fills missing context.trace_id and context.span_id from the active span.
// If either ID conflicts or the span is invalid, both fields stay unchanged.
func SpanContextSink(next mtel.Sink) mtel.Sink {
	return mtel.MapSink(next, func(ctx context.Context, r mtel.Record) mtel.Record {
		if spanSummary(r) || spanEvent(r) {
			return r
		}
		r.Context = otelcontext.WithIDs(r.Context, trace.SpanContextFromContext(ctx))
		return r
	})
}

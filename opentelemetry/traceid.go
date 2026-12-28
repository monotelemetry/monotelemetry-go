package opentelemetry

import (
	"context"

	"go.monotelemetry.io/mtel"
	"go.opentelemetry.io/otel/trace"
)

// TraceIDSink fills a missing context.trace_id from the active OpenTelemetry span.
func TraceIDSink(next mtel.Sink) mtel.Sink {
	return mtel.MapSink(next, func(ctx context.Context, r mtel.Record) mtel.Record {
		if span := trace.SpanContextFromContext(ctx); span.IsValid() {
			r.AddContext("trace_id", span.TraceID().String())
		}
		return r
	})
}

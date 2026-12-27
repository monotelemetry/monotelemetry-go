package opentelemetry

import (
	"context"

	"github.com/monotelemetry/monotelemetry-go"
	"go.opentelemetry.io/otel/trace"
)

func TraceIDSink(next mtel.Sink) mtel.Sink {
	return mtel.MapSink(next, func(ctx context.Context, r mtel.Record) mtel.Record {
		if span := trace.SpanContextFromContext(ctx); span.IsValid() {
			r.AddContext("trace_id", span.TraceID().String())
		}
		return r
	})
}

package opentelemetry

import (
	"context"
	"maps"
	"sync"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/internal/bridge"
	"go.monotelemetry.io/mtel/internal/otelcontext"
	"go.opentelemetry.io/otel/trace"
)

var processorMu sync.Mutex
var processors = make(map[*mtel.Emitter]int)

func trackProcessor(emitter *mtel.Emitter, delta int) {
	processorMu.Lock()
	defer processorMu.Unlock()
	processors[emitter] += delta
	if processors[emitter] == 0 {
		delete(processors, emitter)
	}
	if len(processors) == 0 {
		bridge.Correlate.Store(nil)
		return
	}
	active := maps.Clone(processors)
	var correlate bridge.SpanFields = func(ctx context.Context, target any, fields map[string]string) map[string]string {
		if active[nil] == 0 && active[target.(*mtel.Emitter)] == 0 {
			return fields
		}
		return otelcontext.WithIDs(fields, trace.SpanContextFromContext(ctx))
	}
	bridge.Correlate.Store(&correlate)
}

// SpanContextSink fills missing context.trace_id and context.span_id from the active span.
// If either ID conflicts or the span is invalid, both fields stay unchanged.
func SpanContextSink(next mtel.Sink) mtel.Sink {
	return mtel.MapSink(next, func(ctx context.Context, r mtel.Record) mtel.Record {
		r.Context = otelcontext.WithIDs(r.Context, trace.SpanContextFromContext(ctx))
		return r
	})
}

// Package tracecontext adds incoming W3C trace IDs to individual event destinations.
package tracecontext

import (
	"context"
	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/propagation"
	"maps"
)

// TraceIDSink adds the forwarded W3C trace ID when both trace_id and span_id are absent from the record context.
func TraceIDSink(next mtel.Sink) mtel.Sink {
	return mtel.MapSink(next, func(ctx context.Context, r mtel.Record) mtel.Record {
		_, hasTrace := r.Context["trace_id"]
		_, hasSpan := r.Context["span_id"]
		if hasTrace || hasSpan {
			return r
		}
		parent, _ := propagation.InjectTrace(ctx)
		if parent != "" {
			fields := make(map[string]string, len(r.Context)+1)
			maps.Copy(fields, r.Context)
			fields["trace_id"] = parent[3:35]
			r.Context = fields
		}
		return r
	})
}

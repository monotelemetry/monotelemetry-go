package opentelemetry

import (
	"context"

	"go.monotelemetry.io/mtel"
	"go.opentelemetry.io/otel/trace"
)

// SpanContextSink fills missing context.trace_id and context.span_id from the active span.
// If either ID conflicts or the span is invalid, both fields stay unchanged.
func SpanContextSink(next mtel.Sink) mtel.Sink {
	return mtel.MapSink(next, func(ctx context.Context, r mtel.Record) mtel.Record {
		if spanSummary(r) {
			return r
		}
		traceID, spanID := missingSpanIDs(r.Context, trace.SpanContextFromContext(ctx))
		if traceID != "" {
			if r.Context == nil {
				r.Context = make(map[string]string, 2)
			}
			r.Context["trace_id"] = traceID
			r.Context["span_id"] = spanID
		}
		return r
	})
}

func missingSpanIDs(fields map[string]string, span trace.SpanContext) (string, string) {
	if !span.IsValid() {
		return "", ""
	}
	traceID, hasTrace := fields["trace_id"]
	spanID, hasSpan := fields["span_id"]
	if hasTrace && hasSpan {
		return "", ""
	}
	traceValue, spanValue := span.TraceID().String(), span.SpanID().String()
	if (hasTrace && traceID != traceValue) || (hasSpan && spanID != spanValue) {
		return "", ""
	}
	return traceValue, spanValue
}

package otelcontext

import (
	"context"
	"maps"

	"go.monotelemetry.io/mtel/internal/bridge"
	"go.opentelemetry.io/otel/trace"
)

func WithIDs(fields map[string]string, span trace.SpanContext) map[string]string {
	if !span.IsValid() {
		return fields
	}
	traceID, hasTrace := fields["trace_id"]
	spanID, hasSpan := fields["span_id"]
	if hasTrace && hasSpan {
		return fields
	}
	traceValue, spanValue := span.TraceID().String(), span.SpanID().String()
	if (hasTrace && traceID != traceValue) || (hasSpan && spanID != spanValue) {
		return fields
	}
	result := make(map[string]string, len(fields)+2)
	maps.Copy(result, fields)
	result["trace_id"] = traceValue
	result["span_id"] = spanValue
	return result
}

func Bind(ctx context.Context, span trace.SpanContext) context.Context {
	if !span.IsValid() {
		return ctx
	}
	fields := bridge.Fields(ctx)
	fields.Values = WithIDs(fields.Values, span)
	return context.WithValue(ctx, bridge.FieldsKey{}, fields)
}

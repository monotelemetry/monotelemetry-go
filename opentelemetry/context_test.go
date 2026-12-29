package opentelemetry_test

import (
	"context"
	"log/slog"
	"maps"
	"testing"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/mtelslog"
	"go.monotelemetry.io/mtel/opentelemetry"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func TestSpanContextSink(t *testing.T) {
	span := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
	ctx := trace.ContextWithSpanContext(t.Context(), span)
	pair := map[string]string{"trace_id": span.TraceID().String(), "span_id": span.SpanID().String()}
	var got mtel.Record
	sink := opentelemetry.SpanContextSink(mtel.SinkFunc(func(_ context.Context, r mtel.Record) { got = r }))
	for _, fields := range []map[string]string{nil, {"trace_id": pair["trace_id"]}, {"span_id": pair["span_id"]}, pair} {
		original := maps.Clone(fields)
		sink.Emit(ctx, mtel.Record{Name: "job.started", Context: fields})
		if !maps.Equal(got.Context, pair) || !maps.Equal(original, fields) {
			t.Fatalf("input %v became %v, output %v", original, fields, got.Context)
		}
	}
	for _, fields := range []map[string]string{{"trace_id": ""}, {"span_id": "other"}, {"trace_id": "A", "span_id": "B"}} {
		sink.Emit(ctx, mtel.Record{Name: "job.started", Context: maps.Clone(fields)})
		if !maps.Equal(got.Context, fields) {
			t.Fatalf("input %v, output %v", fields, got.Context)
		}
	}
}

func TestCapturedSpansAndLogsKeepConflictingIDs(t *testing.T) {
	var events []mtel.Record
	app := mtel.New(nil, mtel.SinkFunc(func(_ context.Context, r mtel.Record) { events = append(events, r) }))
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(opentelemetry.NewSpanProcessor(app)))
	defer provider.Shutdown(t.Context())
	logger := slog.New(mtelslog.New(app))
	for _, key := range []string{"trace_id", "span_id"} {
		events = nil
		ctx, span := provider.Tracer("jobs").Start(mtel.With(t.Context(), key, "local"), "job")
		logger.InfoContext(ctx, "working")
		span.AddEvent("step")
		span.End()
		if len(events) != 3 {
			t.Fatalf("got %d events", len(events))
		}
		for _, event := range events {
			if !maps.Equal(event.Context, map[string]string{key: "local"}) {
				t.Fatalf("%s: %v", event.Name, event.Context)
			}
		}
	}
}

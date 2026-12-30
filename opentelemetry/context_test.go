package opentelemetry_test

import (
	"context"
	"log/slog"
	"maps"
	"testing"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/mtelslog"
	"go.monotelemetry.io/mtel/opentelemetry"
	"go.monotelemetry.io/mtel/propagation"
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
		app.Event(ctx, "job.started", nil)
		logger.InfoContext(ctx, "working")
		span.AddEvent("step")
		span.End()
		if len(events) != 4 {
			t.Fatalf("got %d events", len(events))
		}
		for _, event := range events {
			if !maps.Equal(event.Context, map[string]string{key: "local"}) {
				t.Fatalf("%s: %v", event.Name, event.Context)
			}
		}
	}
}

func TestOnlyWrappedSinksFollowUnsampledSpansWithoutChangingBaggage(t *testing.T) {
	var events []mtel.Record
	wire := propagation.Propagator{}
	sink := mtel.SinkFunc(func(ctx context.Context, event mtel.Record) {
		if got := wire.Inject(ctx, nil); got != "file_id=F42" {
			t.Fatalf("%s: baggage %q", event.Name, got)
		}
		events = append(events, event)
	})
	app, other := mtel.New(nil, opentelemetry.SpanContextSink(sink)), mtel.New(nil, sink)
	processor := opentelemetry.NewSpanProcessor(app)
	provider := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample()), sdktrace.WithSpanProcessor(processor))
	defer provider.Shutdown(t.Context())
	tracer := provider.Tracer("storage")
	ctx := mtel.WithEmitter(mtel.With(t.Context(), "file_id", "F42"), app)
	ctx, parent := tracer.Start(ctx, "read")
	defer parent.End()
	mtel.Event(ctx, "file.opened", nil)
	other.Event(ctx, "independent", nil)
	sub, child := tracer.Start(ctx, "lookup")
	app.Event(sub, "cache.miss", nil)
	slog.New(mtelslog.New(app)).InfoContext(sub, "miss")
	child.End()

	shared := opentelemetry.NewSpanProcessor(nil)
	defer shared.Shutdown(t.Context())
	for range 2 {
		if err := processor.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
	}
	other.Event(ctx, "shared", nil)
	if err := shared.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	app.Event(ctx, "detached", nil)
	outer, inner := parent.SpanContext(), child.SpanContext()
	if !outer.IsValid() || !inner.IsValid() || outer.SpanID() == inner.SpanID() {
		t.Fatal("expected distinct span IDs")
	}
	fields := map[string]string{"file_id": "F42"}
	ids := maps.Clone(fields)
	ids["trace_id"] = outer.TraceID().String()
	ids["span_id"] = outer.SpanID().String()
	nested := maps.Clone(ids)
	nested["span_id"] = inner.SpanID().String()
	want := []map[string]string{ids, fields, nested, nested, fields, ids}
	if len(events) != len(want) {
		t.Fatalf("events: %v", events)
	}
	for i, e := range events {
		if !maps.Equal(e.Context, want[i]) {
			t.Errorf("%s: got %v, want %v", e.Name, e.Context, want[i])
		}
	}
}

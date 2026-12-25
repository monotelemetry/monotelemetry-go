package mtel_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/mtelslog"
	"github.com/monotelemetry/monotelemetry-go/mtelzap"
	"github.com/monotelemetry/monotelemetry-go/opentelemetry"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.uber.org/zap"
)

func TestScopedEmitter(t *testing.T) {
	var got []string
	newEmitter := func(service string) *mtel.Emitter {
		return mtel.New(mtel.Fields{"service": service}, mtel.SinkFunc(func(ctx context.Context, r mtel.Record) error {
			if r.Source["service"] != service || r.Context["file_id"] != "F42" || len(r.Context) != 1 {
				t.Fatalf("unexpected record: %+v", r)
			}
			if !strings.HasPrefix(r.Source["location"].(string), "emitter_test.go:") {
				t.Fatalf("unexpected location: %v", r.Source["location"])
			}
			got = append(got, service+"."+r.Name)
			return mtel.Event(ctx, "recursive", nil)
		}))
	}
	app, worker, audit := newEmitter("app"), newEmitter("worker"), newEmitter("audit")
	outer := mtel.With(t.Context(), "file_id", "F42")
	inner := mtel.WithEmitter(outer, worker)
	emit := func(ctx context.Context, name string) {
		t.Helper()
		if err := mtel.Event(ctx, name, nil); err != nil {
			t.Fatal(err)
		}
	}
	emit(inner, "start")
	emit(mtel.WithEmitter(inner, audit), "nested")
	if err := app.Event(inner, "explicit", nil); err != nil {
		t.Fatal(err)
	}
	emit(inner, "done")
	emit(mtel.WithEmitter(outer, app), "restored")
	if got := mtel.Propagation().Inject(inner, nil); got != "file_id=F42" {
		t.Fatalf("unexpected baggage: %s", got)
	}
	want := []string{"worker.start", "audit.nested", "app.explicit", "worker.done", "app.restored"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestScopedAdapterEmitters(t *testing.T) {
	var got []string
	sink := func(_ context.Context, r mtel.Record) error {
		got = append(got, r.Source["service"].(string)+"."+r.Name)
		return nil
	}
	app := mtel.New(mtel.Fields{"service": "app"}, mtel.SinkFunc(sink))
	worker := mtel.New(mtel.Fields{"service": "worker"}, mtel.SinkFunc(sink))
	ctx := mtel.WithEmitter(t.Context(), worker)
	slog.New(mtelslog.New(nil)).InfoContext(ctx, "hello")
	slog.New(mtelslog.New(app)).InfoContext(ctx, "hello")
	zap.New(mtelzap.New(t.Context(), nil)).Info("hello", mtelzap.Context(ctx))
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(opentelemetry.NewSpanProcessor(nil)))
	defer provider.Shutdown(t.Context())
	_, span := provider.Tracer("files").Start(ctx, "index")
	span.AddEvent("indexed")
	if err := provider.ForceFlush(t.Context()); err != nil || len(got) != 3 {
		t.Fatalf("open span leaked events: %v, %v", got, err)
	}
	span.End()
	want := []string{"worker.log", "app.log", "worker.log", "worker.span.started", "worker.indexed", "worker.span.ended"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestEnvelopeFieldOrder(t *testing.T) {
	var buf bytes.Buffer
	app := mtel.New(mtel.Fields{"service": "checkout"}, mtel.JSON(&buf))
	ctx := mtel.With(t.Context(), "order_id", "ord_42")
	if err := app.Event(ctx, "order.created", mtel.Fields{"items": 3}); err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(&buf)
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		t.Fatalf("expected object start, got %v, %v", tok, err)
	}
	var keys []string
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, tok.(string))
		var discard any
		if err := dec.Decode(&discard); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"time", "name", "body", "source", "context"}
	if !slices.Equal(keys, want) {
		t.Fatalf("got envelope key order %v, want %v", keys, want)
	}
}

package mtel_test

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/mtelslog"
	"github.com/monotelemetry/monotelemetry-go/mteltrace"
	"github.com/monotelemetry/monotelemetry-go/mtelzap"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.uber.org/zap"
)

func TestScopedEmitter(t *testing.T) {
	defer mtel.SetDefault(mtel.Default())
	mtel.SetDefault(nil)
	var got []string
	newEmitter := func(service string) *mtel.Emitter {
		return mtel.New(mtel.Fields{"service": service}, func(ctx context.Context, r mtel.Record) error {
			if r.Source["service"] != service || r.Context["file_id"] != "F42" || len(r.Context) != 1 {
				t.Fatalf("unexpected record: %+v", r)
			}
			if !strings.HasPrefix(r.Source["location"].(string), "emitter_test.go:") {
				t.Fatalf("unexpected location: %v", r.Source["location"])
			}
			got = append(got, service+"."+r.Name)
			return mtel.Event(ctx, "recursive", nil)
		})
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
	mtel.SetDefault(app)
	emit(mtel.WithEmitter(inner, audit), "nested")
	if err := app.Event(inner, "explicit", nil); err != nil {
		t.Fatal(err)
	}
	emit(inner, "done")
	emit(outer, "default")
	if got := mtel.Baggage("file_id", "emitter").Inject(inner, nil); got != "file_id=F42" {
		t.Fatalf("unexpected baggage: %s", got)
	}
	want := []string{"worker.start", "audit.nested", "app.explicit", "worker.done", "app.default"}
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
	app := mtel.New(mtel.Fields{"service": "app"}, sink)
	worker := mtel.New(mtel.Fields{"service": "worker"}, sink)
	ctx := mtel.WithEmitter(t.Context(), worker)
	slog.New(mtelslog.New(nil)).InfoContext(ctx, "hello")
	slog.New(mtelslog.New(app)).InfoContext(ctx, "hello")
	zap.New(mtelzap.New(t.Context(), nil)).Info("hello", mtelzap.Context(ctx))
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(mteltrace.NewProcessor(nil)))
	defer provider.Shutdown(t.Context())
	_, span := provider.Tracer("files").Start(ctx, "index")
	span.AddEvent("indexed")
	span.End()
	want := []string{"worker.log", "app.log", "worker.log", "worker.span.started", "worker.indexed", "worker.span.ended"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

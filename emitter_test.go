package mtel_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/dbsink"
	"github.com/monotelemetry/monotelemetry-go/internal/testutil"
	"github.com/monotelemetry/monotelemetry-go/mtelslog"
	"github.com/monotelemetry/monotelemetry-go/mtelzap"
	"github.com/monotelemetry/monotelemetry-go/opentelemetry"
	"github.com/monotelemetry/monotelemetry-go/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.uber.org/zap"
)

func TestScopedEmitter(t *testing.T) {
	var got []string
	newEmitter := func(service string) *mtel.Emitter {
		return mtel.New(mtel.Fields{"service": service}, mtel.SinkFunc(func(ctx context.Context, r mtel.Record) {
			if r.Source["service"] != service || r.Context["file_id"] != "F42" || len(r.Context) != 1 {
				t.Fatalf("unexpected record: %+v", r)
			}
			if !strings.HasPrefix(r.Source["code_location"].(string), "emitter_test.go:") {
				t.Fatalf("unexpected location: %v", r.Source["code_location"])
			}
			got = append(got, service+"."+r.Name)
			mtel.Event(ctx, "recursive", nil)
		}))
	}
	app, worker, audit := newEmitter("app"), newEmitter("worker"), newEmitter("audit")
	outer := mtel.With(t.Context(), "file_id", "F42")
	inner := mtel.WithEmitter(outer, worker)
	mtel.Event(inner, "start", nil)
	mtel.Event(mtel.WithEmitter(inner, audit), "nested", nil)
	app.Event(inner, "explicit", nil)
	mtel.Event(inner, "done", nil)
	mtel.Event(mtel.WithEmitter(outer, app), "restored", nil)
	if got := (propagation.Propagator{}).Inject(inner, nil); got != "file_id=F42" {
		t.Fatalf("unexpected baggage: %s", got)
	}
	want := []string{"worker.start", "audit.nested", "app.explicit", "worker.done", "app.restored"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestScopedAdapterEmitters(t *testing.T) {
	var got []string
	sink := func(_ context.Context, r mtel.Record) {
		got = append(got, r.Source["service"].(string)+"."+r.Name)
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
	app := mtel.New(mtel.Fields{"service": "checkout"}, mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		if err := json.NewEncoder(&buf).Encode(r); err != nil {
			t.Error(err)
		}
	}))
	ctx := mtel.With(t.Context(), "order_id", "ord_42")
	app.Event(ctx, "order.created", mtel.Fields{"items": 3})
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

type destination struct {
	mtel.SinkFunc
	err            error
	flushes, stops int
}

func (d *destination) Flush(context.Context) error {
	d.flushes++
	return d.err
}

func (d *destination) Shutdown(context.Context) error {
	d.stops++
	return d.err
}

func TestFilteredDestinations(t *testing.T) {
	var calls, writes int
	dst := &destination{SinkFunc: func(context.Context, mtel.Record) { writes++ }}
	failed := &destination{SinkFunc: func(context.Context, mtel.Record) {}, err: io.ErrClosedPipe}
	selected := mtel.FilterByName(dst, func(string) bool { calls++; return calls%2 == 1 })
	app := mtel.New(nil, opentelemetry.TraceIDSink(mtel.MultiSink(
		failed,
		mtel.FilterByEvent(mtel.MultiSink(selected), func(mtel.Record) bool { return true }),
		mtel.FilterByName(dst, func(string) bool { return false }),
	)))
	for range 6 {
		app.Event(t.Context(), "file.saved", nil)
	}
	if calls != 6 || writes != 3 {
		t.Fatalf("evaluated %d, delivered %d", calls, writes)
	}
	app.Flush(t.Context())
	app.Shutdown(t.Context())
	if dst.flushes != 1 || dst.stops != 1 || failed.flushes != 1 || failed.stops != 1 {
		t.Fatal("expected one flush and shutdown per destination")
	}
}

func TestEventContinuesAfterSinkPanic(t *testing.T) {
	if msg, parent := testutil.RunIsolated(t); parent {
		if strings.Count(msg, "sink failed to emit an event") != 1 || strings.Contains(msg, "private") {
			t.Fatalf("unexpected diagnostics %q", msg)
		}
		return
	}
	ctx := t.Context()
	failed := errors.New("private sink details")
	var saved []string
	bad := mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		if r.Name == "bad" {
			panic(failed)
		}
	})
	good := mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		saved = append(saved, r.Name)
	})
	app := mtel.New(nil, opentelemetry.TraceIDSink(mtel.MultiSink(bad, good)))
	app.Event(ctx, "bad", nil)
	app.Event(ctx, "ok", nil)
	app.Flush(ctx)
	app.Flush(ctx)
	app.Event(ctx, "bad", nil)
	app.Shutdown(ctx)
	if !slices.Equal(saved, []string{"bad", "ok", "bad"}) {
		t.Fatal(saved)
	}
}

func TestMixedDatabaseErrorsReportedOnce(t *testing.T) {
	if msg, parent := testutil.RunIsolated(t); parent {

		if strings.Count(msg, "JSON encoding failed") != 1 || strings.Count(msg, "write timed out") != 1 {
			t.Fatalf("unexpected diagnostics %q", msg)
		}
		return
	}

	sink, err := dbsink.New("test", dbsink.QueueConfig{}, func(_ context.Context, _ dbsink.Batch) error {
		return context.DeadlineExceeded
	})
	if err != nil {
		t.Fatal(err)
	}
	app := mtel.New(nil, sink)
	ctx := t.Context()
	app.Event(ctx, "invalid", mtel.Fields{"data": make(chan int)})
	app.Event(ctx, "valid", nil)
	app.Event(ctx, "invalid", mtel.Fields{"data": make(chan int)})
	app.Flush(ctx)
	app.Shutdown(ctx)
}

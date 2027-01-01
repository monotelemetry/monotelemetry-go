package mtel_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/mtelslog"
	"go.monotelemetry.io/mtel/mtelzap"
	"go.monotelemetry.io/mtel/opentelemetry"
	"go.monotelemetry.io/mtel/propagation"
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
			if _, ok := r.Source["function"]; ok || r.Source["component"] != "mtel_test" {
				t.Fatalf("unexpected caller fields: %v", r.Source)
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
	if got := propagation.Inject(inner, nil); got != "file_id=F42" {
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
	logger := zap.New(mtelzap.New(nil)).With(mtelzap.Context(ctx))
	logger.Info("bound")
	logger.Info("override", mtelzap.Context(mtel.WithEmitter(ctx, app)))
	logger.Info("restored")
	zap.New(mtelzap.New(app)).Info("fixed", mtelzap.Context(ctx))
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(opentelemetry.NewSpanProcessor(nil)))
	defer provider.Shutdown(t.Context())
	_, span := provider.Tracer("files").Start(ctx, "index")
	span.AddEvent("indexed")
	if err := provider.ForceFlush(t.Context()); err != nil || len(got) != 6 {
		t.Fatalf("open span leaked events: %v, %v", got, err)
	}
	span.End()
	want := []string{"worker.log", "app.log", "worker.log", "app.log", "worker.log", "app.log", "worker.span", "worker.indexed"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestEnvelopeFieldOrder(t *testing.T) {
	var buf bytes.Buffer
	app := mtel.New(mtel.Fields{"service": "checkout"}, &mtel.JSONSink{Writer: &buf})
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
	app := mtel.New(nil, opentelemetry.SpanContextSink(mtel.MultiSink(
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
	if err := app.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := app.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if dst.flushes != 1 || dst.stops != 1 || failed.flushes != 1 || failed.stops != 1 {
		t.Fatal("expected one flush and shutdown per destination")
	}
}

type panickingSink struct{}

func (panickingSink) Emit(context.Context, mtel.Record) { panic("emit") }
func (panickingSink) Flush(context.Context)             { panic("flush") }
func (panickingSink) Shutdown(context.Context)          { panic("shutdown") }

func TestSinkPanicsReachCaller(t *testing.T) {
	ctx := t.Context()
	sink := panickingSink{}
	app := mtel.New(nil, mtel.MultiSink(sink))
	byName := mtel.FilterByName(sink, func(string) bool { panic("name") })
	byEvent := mtel.FilterByEvent(sink, func(mtel.Record) bool { panic("event") })
	for want, run := range map[string]func(){
		"name":     func() { mtel.New(nil, byName).Event(ctx, "test", nil) },
		"event":    func() { mtel.New(nil, byEvent).Event(ctx, "test", nil) },
		"emit":     func() { app.Event(ctx, "test", nil) },
		"flush":    func() { app.Flush(ctx) },
		"shutdown": func() { mtel.New(nil, mtel.MultiSink(sink)).Shutdown(ctx) },
	} {
		t.Run(want, func(t *testing.T) {
			defer func() {
				if got := recover(); got != want {
					t.Fatalf("panic = %v, want %q", got, want)
				}
			}()
			run()
		})
	}
}

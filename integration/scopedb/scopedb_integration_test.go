package scopedb_test

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	driver "github.com/scopedb/goscopedb"
	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/internal/testutil"
	"go.monotelemetry.io/mtel/opentelemetry"
	"go.monotelemetry.io/mtel/scopedb"
	"go.opentelemetry.io/otel/trace"
)

type transport struct {
	emitter *mtel.Emitter
}

func (tr *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if _, ok := mtel.Get(req.Context(), "post_id"); ok {
		return nil, errors.New("leaked request context")
	}
	tr.emitter.Event(req.Context(), "recursive", nil)
	return http.DefaultTransport.RoundTrip(req)
}

func receiver(t *testing.T, receive func(http.ResponseWriter, []mtel.Record)) batch.Sink {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/catalog/databases/analytics/schemas/app/tables/events/ingest" ||
			r.Header.Get("Content-Type") != "application/x-ndjson" || r.Header.Get("Content-Encoding") != "gzip" ||
			r.Header.Get("Authorization") != "Bearer fake-local-key" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		reader, err := gzip.NewReader(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		defer reader.Close()
		var rows []mtel.Record
		dec := json.NewDecoder(reader)
		dec.UseNumber()
		dec.DisallowUnknownFields()
		for dec.More() {
			var row mtel.Record
			if err := dec.Decode(&row); err != nil {
				t.Error(err)
				return
			}
			rows = append(rows, row)
		}
		receive(w, rows)
	}))
	t.Cleanup(server.Close)
	tr := &transport{}
	client, err := driver.NewClient(driver.Config{
		Endpoint: server.URL, APIKey: "fake-local-key", Compression: driver.CompressionGzip,
		HTTPClient: &http.Client{Transport: tr},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	table := client.Table("events")
	table.Database, table.Schema = "analytics", "app"
	sink, err := scopedb.New(table)
	if err != nil {
		t.Fatal(err)
	}
	tr.emitter = mtel.New(nil, mtel.SinkFunc(func(context.Context, mtel.Record) {
		t.Error("recursive export")
	}))
	t.Cleanup(func() { sink.Shutdown(context.Background()) })
	return sink
}

func TestTraceContextAcrossAppend(t *testing.T) {
	received := make(chan mtel.Record, 3)
	sink := receiver(t, func(w http.ResponseWriter, rows []mtel.Record) {
		for _, row := range rows {
			received <- row
		}
		fmt.Fprintf(w, `{"num_rows_inserted":%d}`, len(rows))
	})
	emitter := mtel.New(nil, opentelemetry.SpanContextSink(sink))
	span := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2},
	})
	ctx := trace.ContextWithRemoteSpanContext(t.Context(), span)
	for _, current := range []context.Context{ctx, mtel.With(ctx, "trace_id", "own"), t.Context()} {
		emitter.Event(current, "comment.posted", nil)
	}
	sink.Shutdown(t.Context())
	close(received)
	for _, want := range []map[string]string{
		{"trace_id": span.TraceID().String(), "span_id": span.SpanID().String()},
		{"trace_id": "own"},
		{},
	} {
		if got := (<-received).Context; !reflect.DeepEqual(got, want) {
			t.Fatalf("got context %v, want %v", got, want)
		}
	}
}

func TestAppend(t *testing.T) {
	batches := make(chan []mtel.Record, 2)
	sink := receiver(t, func(w http.ResponseWriter, rows []mtel.Record) {
		batches <- rows
		fmt.Fprintf(w, `{"num_rows_inserted":%d}`, len(rows))
	})
	emitter := mtel.New(mtel.Fields{"service": "comments"}, sink)
	ctx, cancel := context.WithCancel(mtel.With(t.Context(), "post_id", "P1"))
	defer cancel()
	stamp := time.Date(2026, 12, 1, 15, 0, 0, 123456789, time.FixedZone("local", 8*3600))
	nested := []any{true, nil, -2, uint64(math.MaxUint64)}
	row := mtel.Record{
		Time: stamp, Name: "comment.posted", Source: mtel.Fields{"service_version": "v1"},
		Context: map[string]string{"user_id": "U1"},
		Body:    mtel.Fields{"nested": map[string]any{"items": nested}, "count": int64(math.MaxInt64), "note": "a\nb"},
	}
	emitter.Capture(ctx, row)
	cancel()
	nested[0] = false
	row.Context["user_id"] = "changed"
	emitter.Event(t.Context(), "empty", nil)
	emitter.Event(ctx, "request.canceled", nil)
	type reading struct {
		N  float64 `json:"n"`
		OK bool    `json:"ok"`
	}
	emitter.Event(t.Context(), "sample", mtel.Fields{"n": math.NaN(), "value": reading{N: math.Inf(1), OK: true}})
	emitter.Event(t.Context(), "invalid", mtel.Fields{"n": make(chan int)})
	sink.Flush(t.Context())
	emitter.Shutdown(t.Context())
	if len(batches) != 1 {
		t.Fatalf("got %d batches", len(batches))
	}
	rows := <-batches
	want := mtel.Record{
		Time: stamp.UTC(), Name: "comment.posted", Source: mtel.Fields{"service": "comments", "service_version": "v1"},
		Context: map[string]string{"user_id": "U1", "post_id": "P1"},
		Body: mtel.Fields{
			"nested": map[string]any{"items": []any{true, nil, json.Number("-2"), "18446744073709551615"}},
			"count":  json.Number("9223372036854775807"), "note": "a\nb",
		},
	}
	if len(rows) != 5 || !reflect.DeepEqual(rows[0], want) || rows[1].Name != "empty" || rows[1].Body == nil || rows[1].Context == nil {
		t.Fatalf("unexpected rows %#v", rows)
	}
	if rows[2].Name != "request.canceled" || rows[2].Context["post_id"] != "P1" {
		t.Fatalf("lost the canceled request context: %#v", rows[2])
	}
	if rows[4].Name != "invalid" || !reflect.DeepEqual(rows[4].Body, mtel.Fields{"n": nil}) {
		t.Fatal(rows[4])
	}
	if rows[3].Name != "sample" || !reflect.DeepEqual(rows[3].Body, mtel.Fields{"n": nil, "value": map[string]any{"n": nil, "ok": true}}) {
		t.Fatalf("unexpected measurement: %#v", rows[3])
	}
}

func TestFailedAppend(t *testing.T) {
	if msg, parent := testutil.RunIsolated(t); parent {

		if !strings.Contains(msg, "batch write failed") || !strings.Contains(msg, "sink is closed") || strings.Contains(msg, "fake-local-key") {
			t.Fatalf("unexpected diagnostics %q", msg)
		}
		return
	}

	started := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var calls atomic.Int32
	sink := receiver(t, func(w http.ResponseWriter, rows []mtel.Record) {
		switch calls.Add(1) {
		case 1:
			close(started)
			<-release
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"error":{"code":"not_found","message":"missing table fake-local-key"}}`)
		case 2:
			fmt.Fprint(w, `{"num_rows_inserted":1}`)
		default:
			fmt.Fprint(w, `{"num_rows_inserted":0}`)
		}
	})
	e := mtel.New(nil, sink)
	ctx := t.Context()
	e.Event(ctx, "missing", nil)
	wait, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan struct{})
	go func() { sink.Flush(wait); close(result) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("append did not start")
	}
	cancel()
	select {
	case <-result:
	case <-time.After(3 * time.Second):
		t.Fatal("flush ignored cancellation")
	}
	unblock()
	sink.Flush(ctx)
	e.Event(ctx, "valid", nil)
	sink.Flush(ctx)
	e.Event(ctx, "mismatch", nil)
	sink.Shutdown(ctx)
	sink.Shutdown(ctx)
	e.Event(ctx, "late", nil)
	e.Capture(ctx, mtel.Record{Name: "late"})
	sink.Flush(ctx)
	if calls.Load() != 3 {
		t.Fatal("unexpected append")
	}
}

func TestSlowAppend(t *testing.T) {
	if msg, parent := testutil.RunIsolated(t); parent {

		if strings.Count(msg, "queue is full") != 1 || !strings.Contains(msg, "deadline exceeded") {
			t.Fatalf("unexpected diagnostics %q", msg)
		}
		return
	}

	started := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var delivered atomic.Int64
	sink := receiver(t, func(w http.ResponseWriter, rows []mtel.Record) {
		if len(rows) > 256 {
			t.Errorf("oversized batch of %d rows", len(rows))
		}
		if delivered.Add(int64(len(rows))) == 1 {
			close(started)
			<-release
		}
		fmt.Fprintf(w, `{"num_rows_inserted":%d}`, len(rows))
	})
	e := mtel.New(nil, sink)
	ctx := t.Context()
	e.Event(ctx, "slow", nil)
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("partial batch was not exported")
	}
	var producers sync.WaitGroup
	for range 8 {
		producers.Go(func() {
			for range 1025 {
				e.Event(ctx, "queued", nil)
			}
		})
	}
	producers.Wait()
	wait, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := e.Flush(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("flush returned %v", err)
	}
	if err := e.Shutdown(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown returned %v", err)
	}
	unblock()
	if err := e.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if delivered.Load() != 8192 {
		t.Fatalf("got %d rows", delivered.Load())
	}
}

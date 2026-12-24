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

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/scopedb"
	driver "github.com/scopedb/goscopedb"
	"go.opentelemetry.io/otel/trace"
)

type transport struct {
	emitter *mtel.Emitter
}

func (tr *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if _, ok := mtel.Get(req.Context(), "post_id"); ok {
		return nil, errors.New("leaked request context")
	}
	if err := tr.emitter.Event(req.Context(), "recursive", nil); err != nil {
		return nil, err
	}
	return http.DefaultTransport.RoundTrip(req)
}

func receiver(t *testing.T, receive func(http.ResponseWriter, []mtel.Record)) *scopedb.Sink {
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
	sink, err := scopedb.New(table.AppendNDJSON)
	if err != nil {
		t.Fatal(err)
	}
	tr.emitter = mtel.New(nil, func(context.Context, mtel.Record) error {
		return errors.New("recursive export")
	})
	t.Cleanup(func() { _ = sink.Shutdown(context.Background()) })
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
	emitter := mtel.New(nil, sink.Emit)
	span := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2},
	})
	ctx := trace.ContextWithRemoteSpanContext(t.Context(), span)
	for _, current := range []context.Context{ctx, mtel.With(ctx, "trace_id", "own"), t.Context()} {
		if err := emitter.Event(current, "comment.posted", nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	close(received)
	for _, want := range []map[string]string{
		{"trace_id": span.TraceID().String(), "span_id": span.SpanID().String()},
		{"trace_id": "own", "span_id": span.SpanID().String()},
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
	emitter := mtel.New(map[string]string{"service": "comments"}, sink.Emit)
	ctx, cancel := context.WithCancel(mtel.With(t.Context(), "post_id", "P1"))
	defer cancel()
	stamp := time.Date(2026, 12, 1, 15, 0, 0, 123456789, time.FixedZone("local", 8*3600))
	nested := []any{true, nil, -2, uint64(math.MaxUint64)}
	row := mtel.Record{
		Time: stamp, Name: "comment.posted", Source: map[string]string{"version": "v1"},
		Context: map[string]string{"user_id": "U1"},
		Body:    mtel.Fields{"nested": map[string]any{"items": nested}, "count": int64(math.MaxInt64), "note": "a\nb"},
	}
	if err := emitter.Capture(ctx, row); err != nil {
		t.Fatal(err)
	}
	cancel()
	nested[0] = false
	row.Context["user_id"] = "changed"
	if err := emitter.Event(t.Context(), "empty", nil); err != nil {
		t.Fatal(err)
	}
	if err := emitter.Event(ctx, "canceled", nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := emitter.Event(t.Context(), "invalid", mtel.Fields{"n": math.NaN()}); err == nil {
		t.Fatal("accepted invalid JSON")
	}
	if err := sink.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := sink.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(batches) != 1 {
		t.Fatalf("got %d batches", len(batches))
	}
	rows := <-batches
	want := mtel.Record{
		Time: stamp.UTC(), Name: "comment.posted", Source: map[string]string{"service": "comments", "version": "v1"},
		Context: map[string]string{"user_id": "U1", "post_id": "P1"},
		Body: mtel.Fields{
			"nested": map[string]any{"items": []any{true, nil, json.Number("-2"), "18446744073709551615"}},
			"count":  json.Number("9223372036854775807"), "note": "a\nb",
		},
	}
	if len(rows) != 2 || !reflect.DeepEqual(rows[0], want) || rows[1].Name != "empty" || rows[1].Body == nil || rows[1].Context == nil {
		t.Fatalf("unexpected rows %#v", rows)
	}
}

func TestFailedAppend(t *testing.T) {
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
	e := mtel.New(nil, sink.Emit)
	ctx := t.Context()
	if err := e.Event(ctx, "missing", nil); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- sink.Flush(wait) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("append did not start")
	}
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	unblock()
	err := sink.Flush(ctx)
	var api *driver.Error
	if !errors.As(err, &api) || api.HTTPStatus != http.StatusNotFound || strings.Contains(err.Error(), "fake-local-key") {
		t.Fatal("missing or unsafe append error")
	}
	if err := e.Event(ctx, "valid", nil); err != nil {
		t.Fatal(err)
	}
	if err := sink.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := e.Event(ctx, "mismatch", nil); err != nil {
		t.Fatal(err)
	}
	if sink.Shutdown(ctx) == nil || sink.Shutdown(ctx) == nil || calls.Load() != 3 {
		t.Fatal("lost failure or replayed append")
	}
	if e.Event(ctx, "late", nil) == nil || sink.Flush(ctx) == nil {
		t.Fatal("sink still open")
	}
}

func TestSlowAppend(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var delivered atomic.Int64
	sink := receiver(t, func(w http.ResponseWriter, rows []mtel.Record) {
		if len(rows) > 128 {
			t.Errorf("oversized batch of %d rows", len(rows))
		}
		if delivered.Add(int64(len(rows))) == 1 {
			close(started)
			<-release
		}
		fmt.Fprintf(w, `{"num_rows_inserted":%d}`, len(rows))
	})
	e := mtel.New(nil, sink.Emit)
	ctx := t.Context()
	if err := e.Event(ctx, "slow", nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("partial batch was not exported")
	}
	var accepted atomic.Int64
	var producers sync.WaitGroup
	for range 8 {
		producers.Go(func() {
			for range 256 {
				if e.Event(ctx, "queued", nil) == nil {
					accepted.Add(1)
				}
			}
		})
	}
	producers.Wait()
	if accepted.Load() != 1024 {
		t.Fatalf("accepted %d events into a blocked queue", accepted.Load())
	}
	wait, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := sink.Flush(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if err := sink.Shutdown(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	unblock()
	if err := sink.Shutdown(ctx); err != nil || delivered.Load() != accepted.Load()+1 {
		t.Fatalf("delivered %d rows, error %v", delivered.Load(), err)
	}
}

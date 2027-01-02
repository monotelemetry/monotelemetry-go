package mtel_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/internal/testutil"
)

func TestJSONSinkConcurrentEvents(t *testing.T) {
	var output bytes.Buffer
	writer := bufio.NewWriter(&output)
	sink := &mtel.JSONSink{Writer: writer}
	app := mtel.New(mtel.Fields{"service": "uploads", "workers": 4}, sink)
	ctx := t.Context()
	app.Event(ctx, "worker.started", nil)
	app.Flush(ctx)
	if bytes.Count(output.Bytes(), []byte{'\n'}) != 1 {
		t.Fatal("flush did not write the first line")
	}
	output.Reset()
	var group sync.WaitGroup
	for i := range 64 {
		group.Go(func() {
			id := strconv.Itoa(i)
			app.Event(mtel.With(ctx, "file_id", id), "file.uploaded", mtel.Fields{
				"file_id": "local", "note": "上传\n" + id, "flags": []any{false, nil},
			})
		})
	}
	group.Wait()
	app.Shutdown(ctx)
	seen := make(map[string]bool)
	for line := range bytes.Lines(output.Bytes()) {
		var record mtel.Record
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatal(err)
		}
		id := record.Context["file_id"]
		if id == "" || seen[id] || line[len(line)-1] != '\n' || record.Time.IsZero() ||
			record.Name != "file.uploaded" || record.Source["service"] != "uploads" ||
			record.Source["workers"] != float64(4) || record.Body["file_id"] != "local" ||
			record.Body["note"] != "上传\n"+id || !reflect.DeepEqual(record.Body["flags"], []any{false, nil}) {
			t.Fatalf("unexpected event: %s", line)
		}
		seen[id] = true
	}
	if len(seen) != 64 {
		t.Fatalf("wrote %d distinct events", len(seen))
	}
}

func TestJSONSinkNonFiniteNumbers(t *testing.T) {
	type Score float64
	type Stats struct {
		Score   Score     `json:"score"`
		Samples []float32 `json:"samples"`
		Empty   int       `json:"empty,omitempty"`
		Hidden  string    `json:"-"`
	}
	var output bytes.Buffer
	app := mtel.New(mtel.Fields{"limit": math.Inf(1)}, &mtel.JSONSink{Writer: &output})
	samples := []float32{1.5, float32(math.Inf(-1))}
	app.Event(t.Context(), "measurement", mtel.Fields{
		"stats": Stats{Score: Score(math.NaN()), Samples: samples, Hidden: "private"},
		"label": "NaN", "bytes": []byte("x"), "n": json.Number("42"),
	})
	var got mtel.Record
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	want := mtel.Fields{
		"stats": map[string]any{"samples": []any{1.5, nil}, "score": nil},
		"label": "NaN", "bytes": "eA==", "n": float64(42),
	}
	if limit, ok := got.Source["limit"]; !ok || limit != nil || !reflect.DeepEqual(got.Body, want) {
		t.Fatalf("unexpected record: %#v", got)
	}
	if !math.IsInf(float64(samples[1]), -1) {
		t.Fatal("changed the original samples")
	}
}

type recoveringWriter struct {
	calls int
	line  string
}

func (w *recoveringWriter) Write(p []byte) (int, error) {
	w.calls++
	if w.calls < 3 {
		return 0, errors.New("private writer error")
	}
	w.line = string(p)
	return len(p), nil
}

type brokenField struct{}

func (brokenField) MarshalJSON() ([]byte, error) { panic("private details") }

func TestJSONSinkIsolatesFailures(t *testing.T) {
	if text, parent := testutil.RunIsolated(t); parent {
		if strings.Count(text, "JSONSink write failed") != 1 ||
			strings.Count(text, "JSON encoding failed") != 1 || strings.Contains(text, "private") {
			t.Fatal(text)
		}
		return
	}
	var writer recoveringWriter
	var delivered int
	app := mtel.New(nil, mtel.MultiSink(&mtel.JSONSink{Writer: &writer},
		mtel.SinkFunc(func(context.Context, mtel.Record) { delivered++ })))
	for _, invalid := range []any{make(chan int), brokenField{}} {
		app.Event(t.Context(), "file.uploaded", mtel.Fields{"invalid": invalid})
		app.Event(t.Context(), "file.uploaded", mtel.Fields{"label": "private"})
	}
	app.Event(t.Context(), "file.indexed", nil)
	app.Shutdown(t.Context())
	if delivered != 5 || writer.calls != 5 || !strings.Contains(writer.line, "file.indexed") {
		t.Fatal("failed writes stopped delivery")
	}
}

func TestJSONSinkKeepsOtherFieldsOnEncodingFailure(t *testing.T) {
	cycle := map[string]any{}
	cycle["self"] = cycle
	for _, value := range []any{cycle, brokenField{}, make(chan int)} {
		var output bytes.Buffer
		app := mtel.New(mtel.Fields{"bad": value, "service": "files"}, &mtel.JSONSink{Writer: &output})
		app.Event(t.Context(), "saved", mtel.Fields{"bad": value, "ok": true})
		var row mtel.Record
		if err := json.Unmarshal(output.Bytes(), &row); err != nil {
			t.Fatal(err)
		}
		if bad, ok := row.Source["bad"]; !ok || bad != nil || row.Source["service"] != "files" || !reflect.DeepEqual(row.Body, mtel.Fields{"bad": nil, "ok": true}) {
			t.Fatal(row)
		}
	}
}

type countedField struct{ calls int }

func (f *countedField) MarshalJSON() ([]byte, error) {
	f.calls++
	return []byte(`"ready"`), nil
}

func TestJSONSinkConvertsEachFieldOnce(t *testing.T) {
	for _, key := range []string{"a", "z"} {
		var output bytes.Buffer
		field := new(countedField)
		app := mtel.New(nil, &mtel.JSONSink{Writer: &output})
		app.Event(t.Context(), "measurement", mtel.Fields{key: field, "score": math.NaN()})
		var record mtel.Record
		if err := json.Unmarshal(output.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		if field.calls != 1 || !reflect.DeepEqual(record.Body, mtel.Fields{key: "ready", "score": nil}) {
			t.Fatal(field.calls, record.Body)
		}
	}
}

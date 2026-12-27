package integration_test

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/integration/testdata/comments"
	"github.com/monotelemetry/monotelemetry-go/internal/testutil"
	"github.com/monotelemetry/monotelemetry-go/propagation"
)

func TestLibraryUsesApplicationEmitter(t *testing.T) {
	if _, parent := testutil.RunIsolated(t); parent {
		return
	}
	ctx := mtel.With(t.Context(), "post_id", "P42")
	comments.Post(ctx, "before")

	var records []mtel.Record
	sink := mtel.TraceIDSink(mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		records = append(records, r)
	}))
	if err := mtel.SetDefault(mtel.New(mtel.Fields{"service": "api"}, sink)); err != nil {
		t.Fatal(err)
	}
	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	ctx = propagation.Propagator{}.ExtractTrace(ctx, []string{parent}, nil)
	local := mtel.WithEmitter(ctx, mtel.New(mtel.Fields{"service": "job"}, sink))
	comments.Post(local, "C1")
	comments.Post(ctx, "C2")

	if len(records) != 2 {
		t.Fatal(records)
	}
	for i, want := range []struct{ service, comment string }{{"job", "C1"}, {"api", "C2"}} {
		r := records[i]
		fields := map[string]string{"post_id": "P42", "comment_id": want.comment, "trace_id": parent[3:35]}
		if r.Name != "comment.posted" || r.Source["service"] != want.service ||
			r.Source["component"] != "comments" || !maps.Equal(r.Context, fields) {
			t.Fatal(r)
		}
	}
}

type collector struct{ names []string }

func (c *collector) Emit(_ context.Context, record mtel.Record) {
	c.names = append(c.names, record.Name)
}

type gated struct{ collector }

func (g *gated) Enabled(name string) bool { return name == "file.uploaded" }

func TestOptionalSinkFiltering(t *testing.T) {
	var all collector
	var uploads gated
	app := mtel.New(nil, mtel.MultiSink(&all, mtel.TraceIDSink(&uploads)))
	app.Event(t.Context(), "file.uploaded", nil)
	app.Event(t.Context(), "file.indexed", nil)
	if !slices.Equal(all.names, []string{"file.uploaded", "file.indexed"}) || !slices.Equal(uploads.names, []string{"file.uploaded"}) {
		t.Fatal(all.names, uploads.names)
	}
}

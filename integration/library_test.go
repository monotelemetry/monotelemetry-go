package integration_test

import (
	"context"
	"maps"
	"testing"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/integration/testdata/comments"
)

func TestLibraryUsesApplicationEmitter(t *testing.T) {
	ctx := mtel.With(t.Context(), "post_id", "P42")
	if err := comments.Post(ctx, "before"); err != nil {
		t.Fatal(err)
	}

	var records []mtel.Record
	sink := mtel.TraceIdSink(mtel.SinkFunc(func(_ context.Context, r mtel.Record) error {
		records = append(records, r)
		return nil
	}))
	if err := mtel.SetDefault(mtel.New(mtel.Fields{"service": "api"}, sink)); err != nil {
		t.Fatal(err)
	}
	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	ctx = mtel.Propagation().ExtractTrace(ctx, []string{parent}, nil)
	local := mtel.WithEmitter(ctx, mtel.New(mtel.Fields{"service": "job"}, sink))
	if err := comments.Post(local, "C1"); err != nil {
		t.Fatal(err)
	}
	if err := comments.Post(ctx, "C2"); err != nil {
		t.Fatal(err)
	}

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

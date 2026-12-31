package scopedb_test

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/scopedb"
)

func TestLargeEventUsesItsOwnBatchWithinBufferLimit(t *testing.T) {
	var batches []int
	sink, err := scopedb.NewWithQueue(func(_ context.Context, data []byte) (int, error) {
		if bytes.Count(data, []byte{'\n'}) != 1 {
			t.Error("expected one row per batch")
		}
		batches = append(batches, len(data))
		return 1, nil
	}, batch.QueueConfig{MaxBufferedBytes: 6 << 20})
	if err != nil {
		t.Fatal(err)
	}
	app := mtel.New(nil, sink)
	app.Event(t.Context(), "before", nil)
	app.Event(t.Context(), "large", mtel.Fields{"payload": strings.Repeat("x", 5<<20)})
	app.Event(t.Context(), "oversized", mtel.Fields{"payload": strings.Repeat("x", 6<<20)})
	app.Event(t.Context(), "after", nil)
	app.Shutdown(t.Context())
	if len(batches) != 3 || batches[1] < 5<<20 || batches[1] > 6<<20 {
		t.Fatalf("unexpected batch sizes: %v", batches)
	}
}

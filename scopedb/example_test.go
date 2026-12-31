package scopedb_test

import (
	"context"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/scopedb"
)

func ExampleNew() {
	record := func(appendRows func(context.Context, []byte) (int, error)) error {
		sink, err := scopedb.New(appendRows)
		if err != nil {
			return err
		}
		app := mtel.New(mtel.Fields{"service": "uploads"}, sink)
		defer app.Shutdown(context.Background())
		app.Event(context.Background(), "file.uploaded", mtel.Fields{"size_bytes": 4096})
		return nil
	}
	_ = record
}

func ExampleNewWithQueue() {
	record := func(appendRows func(context.Context, []byte) (int, error)) error {
		sink, err := scopedb.NewWithQueue(appendRows, batch.QueueConfig{MaxQueueSize: 1024})
		if err != nil {
			return err
		}
		app := mtel.New(mtel.Fields{"service": "uploads"}, sink)
		defer app.Shutdown(context.Background())
		app.Event(context.Background(), "file.uploaded", mtel.Fields{"size_bytes": 4096})
		return nil
	}
	_ = record
}

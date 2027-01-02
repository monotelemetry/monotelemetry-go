package batch_test

import (
	"context"

	driver "github.com/scopedb/goscopedb"
	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/scopedb"
)

func ExampleSink_emit() {
	record := func(ctx context.Context, table *driver.Table) error {
		sink, err := scopedb.New(table)
		if err != nil {
			return err
		}
		sink.Emit(ctx, mtel.Record{Name: "file.uploaded"})
		return sink.Shutdown(ctx)
	}
	_ = record
}

func ExampleSink_flush() {
	checkpoint := func(ctx context.Context, sink batch.Sink) error {
		return sink.Flush(ctx)
	}
	_ = checkpoint
}

func ExampleSink_shutdown() {
	finish := func(ctx context.Context, sink batch.Sink) error {
		return sink.Shutdown(ctx)
	}
	_ = finish
}

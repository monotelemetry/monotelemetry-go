package scopedb_test

import (
	"context"

	driver "github.com/scopedb/goscopedb"
	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/scopedb"
)

func ExampleNew() {
	record := func(table *driver.Table) error {
		sink, err := scopedb.New(table)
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

func ExampleNewWithOptions() {
	record := func(table *driver.Table) error {
		sink, err := scopedb.NewWithOptions(context.Background(), table, batch.Options{AutoCreateTable: true, MaxQueueSize: 1024})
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

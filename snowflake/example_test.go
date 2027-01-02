package snowflake_test

import (
	"context"
	"database/sql"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/snowflake"
)

func ExampleNew() {
	record := func(db *sql.DB) error {
		sink, err := snowflake.New(db, "events")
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
	record := func(db *sql.DB) error {
		sink, err := snowflake.NewWithOptions(context.Background(), db, "events", batch.Options{AutoCreateTable: true, MaxQueueSize: 1024})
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

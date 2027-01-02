package clickhouse_test

import (
	"context"
	"io"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/clickhouse"
)

func ExampleClient_exec() {
	execute := func(ctx context.Context, client clickhouse.Client, statement string) error {
		return client.Exec(ctx, statement)
	}
	_ = execute
}

func ExampleClient_insertFormat() {
	insert := func(client clickhouse.Client, rows io.Reader) error {
		return client.InsertFormat(context.Background(), "JSONEachRow", "INSERT INTO events", rows)
	}
	_ = insert
}

func ExampleNew() {
	record := func(client clickhouse.Client) error {
		sink, err := clickhouse.New(client, "telemetry.events")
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
	record := func(client clickhouse.Client) error {
		sink, err := clickhouse.NewWithOptions(context.Background(), client, "telemetry.events", clickhouse.Options{AutoCreateTable: true, MaxQueueSize: 1024})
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

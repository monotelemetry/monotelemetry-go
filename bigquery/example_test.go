package bigquery_test

import (
	"context"
	"net/http"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/bigquery"
)

func ExampleNew() {
	record := func(client *http.Client) error {
		sink, err := bigquery.New(client, "project.telemetry.events")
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
	record := func(client *http.Client) error {
		sink, err := bigquery.NewWithOptions(context.Background(), client, "project.telemetry.events", batch.Options{AutoCreateTable: true, MaxQueueSize: 1024})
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

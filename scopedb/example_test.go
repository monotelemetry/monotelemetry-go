package scopedb_test

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"strings"

	"go.monotelemetry.io/mtel"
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
		sink, err := scopedb.NewWithQueue(appendRows, scopedb.QueueConfig{MaxQueueSize: 1024})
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

func ExampleSink_emit() {
	sink, err := scopedb.New(func(_ context.Context, data []byte) (int, error) {
		fmt.Println(strings.Contains(string(data), "file.uploaded"))
		return len(data), nil
	})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	sink.Emit(ctx, mtel.Record{Name: "file.uploaded"})
	sink.Shutdown(ctx)
	// Output: true
}

func ExampleSink_flush() {
	var rows bytes.Buffer
	sink, err := scopedb.New(func(_ context.Context, data []byte) (int, error) { return rows.Write(data) })
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	defer sink.Shutdown(ctx)
	sink.Emit(ctx, mtel.Record{Name: "file.indexed"})
	sink.Flush(ctx)
	fmt.Println(strings.Contains(rows.String(), "file.indexed"))
	// Output: true
}

func ExampleSink_shutdown() {
	var rows bytes.Buffer
	sink, err := scopedb.New(func(_ context.Context, data []byte) (int, error) { return rows.Write(data) })
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	sink.Emit(ctx, mtel.Record{Name: "file.uploaded"})
	sink.Shutdown(ctx)
	fmt.Println(rows.Len() > 0)
	// Output: true
}

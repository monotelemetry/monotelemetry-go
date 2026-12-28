package mtel_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"log"
	"time"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/propagation"
)

func ExampleRecord_AddContext() {
	r := mtel.Record{Context: map[string]string{"file_id": "F42"}}
	r.AddContext("file_id", "F99")
	fmt.Println(r.Context["file_id"])
	// Output: F42
}

func ExampleInit() {
	if err := mtel.Init("uploads", mtel.TerminalSink{}); err != nil {
		log.Fatal(err)
	}
	mtel.Event(context.Background(), "file.uploaded", mtel.Fields{"size_bytes": 4096})
}

func ExampleDefault() {
	if app := mtel.Default(); app != nil {
		app.Shutdown(context.Background())
	}
}

func ExampleSetDefault() {
	app := mtel.New(mtel.Fields{"service": "uploads", "region": "eu"}, mtel.TerminalSink{})
	if err := mtel.SetDefault(app); err != nil {
		log.Fatal(err)
	}
}

func ExampleNew() {
	app := mtel.New(mtel.Fields{"service": "uploads"}, mtel.TerminalSink{})
	app.Event(context.Background(), "file.uploaded", mtel.Fields{"size_bytes": 4096})
}

func ExampleWithEmitter() {
	app := mtel.New(mtel.Fields{"service": "uploads"}, mtel.TerminalSink{})
	ctx := mtel.With(context.Background(), "file_id", "F42")
	ctx = mtel.WithEmitter(ctx, app)
	mtel.Event(ctx, "file.indexed", nil)
}

func ExampleEmitterFromContext() {
	app := mtel.New(mtel.Fields{"service": "uploads"}, mtel.TerminalSink{})
	ctx := mtel.WithEmitter(context.Background(), app)
	fmt.Println(mtel.EmitterFromContext(ctx) == app)
	// Output: true
}

func ExampleWith() {
	ctx := mtel.With(context.Background(), "file_id", "F42")
	child := mtel.With(ctx, "file_id", "F43")
	fmt.Println(mtel.Get(ctx, "file_id"))
	fmt.Println(mtel.Get(child, "file_id"))
	// Output:
	// F42 true
	// F43 true
}

func ExampleGet() {
	ctx := mtel.With(context.Background(), "file_id", "F42")
	fmt.Println(mtel.Get(ctx, "file_id"))
	// Output: F42 true
}

func ExampleEvent() {
	sink := mtel.SinkFunc(func(_ context.Context, r mtel.Record) { fmt.Println(r.Name) })
	ctx := mtel.WithEmitter(context.Background(), mtel.New(nil, sink))
	mtel.Event(ctx, "file.indexed", mtel.Fields{"page_count": 3})
	// Output: file.indexed
}

func ExampleEmitter_Event() {
	ctx := mtel.With(context.Background(), "file_id", "F42")
	app := mtel.New(nil, mtel.SinkFunc(func(_ context.Context, r mtel.Record) { fmt.Println(r.Context["file_id"]) }))
	app.Event(ctx, "file.indexed", nil)
	// Output: F42
}

func ExampleEmitter_Capture() {
	ctx := mtel.With(context.Background(), "file_id", "F42")
	app := mtel.New(nil, mtel.SinkFunc(func(_ context.Context, r mtel.Record) { fmt.Println(r.Name, r.Context["file_id"]) }))
	app.Capture(ctx, mtel.Record{Name: "file.imported"})
	// Output: file.imported F42
}

func ExampleSink_emit() {
	var sink mtel.Sink = mtel.TerminalSink{}
	sink.Emit(context.Background(), mtel.Record{Time: time.Now(), Name: "file.uploaded"})
}

func ExampleSinkFunc_Enabled() {
	var sink mtel.SinkFunc
	fmt.Println(sink.Enabled("file.indexed"))
	// Output: false
}

func ExampleSinkFunc_Emit() {
	sink := mtel.SinkFunc(func(_ context.Context, r mtel.Record) { fmt.Println(r.Name) })
	sink.Emit(context.Background(), mtel.Record{Name: "file.uploaded"})
	// Output: file.uploaded
}

func ExampleMultiSink() {
	sink := mtel.SinkFunc(func(_ context.Context, r mtel.Record) { fmt.Println(r.Name) })
	sizes := mtel.SinkFunc(func(_ context.Context, r mtel.Record) { fmt.Println(r.Body["size_bytes"]) })
	app := mtel.New(nil, mtel.MultiSink(sink, sizes))
	app.Event(context.Background(), "file.uploaded", mtel.Fields{"size_bytes": 4096})
	// Output:
	// file.uploaded
	// 4096
}

func ExampleTraceIDSink() {
	p := propagation.Propagator{}
	parents := []string{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
	ctx := p.ExtractTrace(context.Background(), parents, nil)
	sink := mtel.SinkFunc(func(_ context.Context, r mtel.Record) { fmt.Println(r.Context["trace_id"]) })
	mtel.New(nil, mtel.TraceIDSink(sink)).Event(ctx, "file.uploaded", nil)
	// Output: 4bf92f3577b34da6a3ce929d0e0e4736
}

func ExampleMapSink() {
	sink := mtel.SinkFunc(func(_ context.Context, r mtel.Record) { fmt.Println(r.Name) })
	mapped := mtel.MapSink(sink, func(_ context.Context, r mtel.Record) mtel.Record {
		r.Name = "archive." + r.Name
		return r
	})
	mtel.New(nil, mapped).Event(context.Background(), "file.uploaded", nil)
	// Output: archive.file.uploaded
}

func ExampleFilterByName() {
	sink := mtel.SinkFunc(func(_ context.Context, r mtel.Record) { fmt.Println(r.Name) })
	uploads := mtel.FilterByName(sink, func(name string) bool { return name == "file.uploaded" })
	app := mtel.New(nil, uploads)
	app.Event(context.Background(), "file.uploaded", nil)
	app.Event(context.Background(), "file.indexed", nil)
	// Output: file.uploaded
}

func ExampleFilterByEvent() {
	sink := mtel.SinkFunc(func(_ context.Context, r mtel.Record) { fmt.Println(r.Name) })
	ctx := mtel.With(context.Background(), "file_id", "F42")
	selected := mtel.FilterByEvent(sink, func(r mtel.Record) bool { return r.Context["file_id"] == "F42" })
	mtel.New(nil, selected).Event(ctx, "file.indexed", nil)
	// Output: file.indexed
}

func ExampleEmitter_Flush() {
	app := mtel.New(mtel.Fields{"service": "uploads"}, mtel.TerminalSink{})
	ctx := context.Background()
	app.Event(ctx, "file.uploaded", nil)
	app.Flush(ctx)
	app.Event(ctx, "file.indexed", nil)
}

func ExampleEmitter_Shutdown() {
	app := mtel.New(mtel.Fields{"service": "uploads"}, mtel.TerminalSink{})
	ctx := context.Background()
	defer app.Shutdown(ctx)
	app.Event(ctx, "file.indexed", nil)
}

func ExampleTerminalSink_Emit() {
	sink := mtel.TerminalSink{ShowSource: true}
	sink.Emit(context.Background(), mtel.Record{Time: time.Now(), Name: "file.uploaded", Source: mtel.Fields{"service": "uploads"}})
}

func ExampleJSONSink_Emit() {
	sink := &mtel.JSONSink{}
	sink.Emit(context.Background(), mtel.Record{Time: time.Unix(0, 0), Name: "file.uploaded"})
	// Output: {"time":"1970-01-01T00:00:00Z","name":"file.uploaded","body":{},"source":{},"context":{}}
}

func ExampleJSONSink_Flush() {
	var output bytes.Buffer
	sink := &mtel.JSONSink{Writer: bufio.NewWriter(&output)}
	ctx := context.Background()
	sink.Emit(ctx, mtel.Record{Time: time.Unix(0, 0), Name: "file.indexed"})
	sink.Flush(ctx)
	fmt.Print(output.String())
	// Output: {"time":"1970-01-01T00:00:00Z","name":"file.indexed","body":{},"source":{},"context":{}}
}

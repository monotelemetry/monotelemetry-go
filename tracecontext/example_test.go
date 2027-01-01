package tracecontext_test

import (
	"context"
	"fmt"
	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/propagation"
	"go.monotelemetry.io/mtel/tracecontext"
)

func ExampleTraceIDSink() {
	parents := []string{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
	ctx := propagation.ExtractTrace(context.Background(), parents, nil)
	sink := mtel.SinkFunc(func(_ context.Context, r mtel.Record) { fmt.Println(r.Context["trace_id"]) })
	mtel.New(nil, tracecontext.TraceIDSink(sink)).Event(ctx, "file.uploaded", nil)
	// Output: 4bf92f3577b34da6a3ce929d0e0e4736
}

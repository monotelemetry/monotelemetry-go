package opentelemetry_test

import (
	"context"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/opentelemetry"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func ExampleNewSink() {
	provider := sdklog.NewLoggerProvider()
	defer provider.Shutdown(context.Background())
	app := mtel.New(nil, opentelemetry.NewSink(provider))
	app.Event(context.Background(), "file.indexed", nil)
}

func ExampleNewSinkFromProcessor() {
	export := func(processor sdklog.Processor) {
		app := mtel.New(nil, opentelemetry.NewSinkFromProcessor(processor))
		defer app.Shutdown(context.Background())
		app.Event(context.Background(), "file.indexed", nil)
	}
	_ = export
}

func ExampleNewSpanProcessor() {
	app := mtel.New(mtel.Fields{"service": "uploads"}, mtel.TerminalSink{})
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(opentelemetry.NewSpanProcessor(app)))
	defer provider.Shutdown(context.Background())
	_, span := provider.Tracer("uploads").Start(context.Background(), "index")
	span.End()
}

func ExampleSpanContextSink() {
	provider := sdktrace.NewTracerProvider()
	defer provider.Shutdown(context.Background())
	ctx, span := provider.Tracer("uploads").Start(context.Background(), "index")
	defer span.End()
	app := mtel.New(nil, opentelemetry.SpanContextSink(mtel.TerminalSink{}))
	app.Event(ctx, "file.indexed", nil)
}

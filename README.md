# MonoTelemetry for Go

MonoTelemetry is an open event format. The Go SDK records what happens in your application and carries shared IDs through related work. You can follow one file across services or compare uploads across projects using the same events.

[**Go guide**](https://monotelemetry.io/docs/sdk/go) · [**API reference**](https://pkg.go.dev/go.monotelemetry.io/mtel) · [**Event specification**](https://monotelemetry.io/docs/specification)

## Record related events

Use Go 1.27.3 or later. In an empty directory, create a Go module and add the SDK.

```sh
go mod init example.com/uploads
go get go.monotelemetry.io/mtel
```

Save this as `main.go`.

```go
package main

import (
	"context"
	"log"

	"go.monotelemetry.io/mtel"
)

func main() {
	if err := mtel.Init("uploads", mtel.TerminalSink{}); err != nil {
		log.Fatal(err)
	}

	ctx := mtel.With(context.Background(), "project_id", "P7")
	ctx = mtel.With(ctx, "file_id", "F42")
	mtel.Event(ctx, "file.uploaded", mtel.Fields{"size_bytes": 4096})
	mtel.Event(ctx, "file.indexed", mtel.Fields{"pages": 3})
}
```

Run `go run .`. Look for `file.uploaded` and `file.indexed` in the terminal. Both lines should include `project_id="P7"` and `file_id="F42"`.

- **Body** describes one occurrence. Only the upload records `size_bytes` and only indexing records `pages`.
- **Source** describes where the event came from. The emitter supplies `service`. The terminal hides source fields by default.
- **Context** carries the IDs shared by both events. Each call to `mtel.With` returns a new context. Pass it to the code that records related events.

## Carry IDs into a goroutine

A new goroutine needs the same `context.Context`. Pass it explicitly and wait for the goroutine to finish before exiting.

Replace `main.go` with this example.

```go
package main

import (
	"context"
	"log"
	"sync"

	"go.monotelemetry.io/mtel"
)

func index(ctx context.Context) {
	mtel.Event(ctx, "file.indexed", mtel.Fields{"pages": 3})
}

func main() {
	if err := mtel.Init("uploads", mtel.TerminalSink{}); err != nil {
		log.Fatal(err)
	}

	ctx := mtel.With(context.Background(), "project_id", "P7")
	ctx = mtel.With(ctx, "file_id", "F42")
	mtel.Event(ctx, "file.uploaded", mtel.Fields{"size_bytes": 4096})

	var tasks sync.WaitGroup
	tasks.Go(func() { index(ctx) })
	tasks.Wait()
}
```

Run `go run .` again. Both events should still carry `project_id="P7"` and `file_id="F42"`.

## Choose a destination

Pass a sink to `mtel.Init` once at startup. `mtel.TerminalSink` writes a summary to standard error. Use `&mtel.JSONSink{}` for [JSON Lines](https://monotelemetry.io/docs/sdk/go#json-lines) on standard output.

To store events, choose a [database sink](https://monotelemetry.io/docs/sdk/go#database-sinks). To create a missing table at startup, pass the database package’s options to `NewWithOptions`, for example `duckdb.Options{AutoCreateTable: true}`.

For a buffered sink, wait for active goroutines and call `mtel.Default().Shutdown(ctx)` with a live context before closing the database client. Use `Flush(ctx)` when more events will follow. Both calls return context cancellation or timeout errors. Delivery failures go to standard error.

Use `mtel.New` for an independent emitter. `mtel.WithEmitter(ctx, app)` selects it for downstream calls and keeps the existing IDs. See [custom emitters and routing](https://monotelemetry.io/docs/sdk/go#custom-emitters-and-routing) for filtering and sending events to multiple destinations.

## Integrations

Enable propagation only on [trusted routes and clients](https://monotelemetry.io/docs/context-propagation#trust-boundaries). The adapters carry shared IDs in W3C Baggage and forward incoming Trace Context.

- [HTTP and gRPC](https://monotelemetry.io/docs/sdk/go#http-and-grpc-propagation) — net/http and gRPC.
- [Database sinks](https://monotelemetry.io/docs/sdk/go#database-sinks) — BigQuery, ClickHouse, DuckDB, PostgreSQL, ScopeDB and Snowflake.
- [Log and span capture](https://monotelemetry.io/docs/sdk/go#log-and-span-capture) — slog, zap and OpenTelemetry spans.
- [OpenTelemetry export](https://monotelemetry.io/docs/sdk/go#opentelemetry-export) — use an existing logger provider or configure an OTLP exporter.

## Look up an API

Use `go doc go.monotelemetry.io/mtel.With` to look up a function locally. Use `go doc go.monotelemetry.io/mtel.Emitter` to list the methods on an independent emitter.

## License

This project is licensed under the [Apache License, Version 2.0](LICENSE).

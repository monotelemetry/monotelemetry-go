// Package batch defines the writer lifecycle shared by database sinks.
package batch

import (
	"context"

	"go.monotelemetry.io/mtel"
)

// Sink queues database writes. Use the emitter to shut down a shared sink.
// Direct shutdown stops the writer for all emitters. The caller owns the database client.
type Sink interface {
	// Emit enqueues one record. A full queue drops the new record.
	Emit(context.Context, mtel.Record)
	// Flush waits for pending writes without stopping the writer. It returns ctx.Err() if interrupted.
	Flush(context.Context) error
	// Shutdown stops accepting records and waits for pending writes. If ctx ends first,
	// it returns ctx.Err(). Call Shutdown again with a fresh context to finish waiting.
	Shutdown(context.Context) error
}

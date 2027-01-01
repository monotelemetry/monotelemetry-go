// Package batch defines the queue limits and lifecycle shared by database sinks.
package batch

import (
	"context"

	"go.monotelemetry.io/mtel"
)

// QueueConfig limits pending writes. Zero selects the default for each limit.
// Constructors reject negative limits.
type QueueConfig struct {
	// MaxQueueSize bounds the number of queued events. The default is 8,192.
	MaxQueueSize int
	// MaxBufferedBytes bounds pending data in bytes. The default is 16 MiB.
	MaxBufferedBytes int
}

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

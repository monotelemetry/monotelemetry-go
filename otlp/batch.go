package otlp

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/monotelemetry/monotelemetry-go"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"google.golang.org/grpc"
)

type Batch struct {
	stream   stream
	exporter *exporter
	mu       sync.RWMutex
	closed   bool
	initErr  error
}

func BatchHTTP(endpoint string, options ...HTTPOption) (*Batch, error) {
	e, err := httpExporter(endpoint, options...)
	if err != nil {
		return nil, err
	}
	return newBatch(e), nil
}

func BatchGRPC(conn *grpc.ClientConn) *Batch {
	e, err := grpcExporter(conn)
	if err != nil {
		return &Batch{initErr: err}
	}
	return newBatch(e)
}

func newBatch(e *exporter) *Batch {
	batch := sdklog.NewBatchProcessor(e, sdklog.WithMaxQueueSize(1024), sdklog.WithExportMaxBatchSize(128), sdklog.WithExportInterval(200*time.Millisecond))
	return &Batch{stream: stream{processor: batch}, exporter: e}
}

func (b *Batch) Emit(ctx context.Context, r mtel.Record) error {
	if b.initErr != nil {
		return b.initErr
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return errors.New("otlp: batch closed")
	}
	return b.stream.emit(ctx, r)
}

func (b *Batch) Shutdown(ctx context.Context) error {
	if b.initErr != nil {
		return b.initErr
	}
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	err := b.stream.processor.Shutdown(ctx)
	if failure := b.exporter.failure.Load(); failure != nil && !errors.Is(err, *failure) {
		return errors.Join(*failure, err)
	}
	return err
}

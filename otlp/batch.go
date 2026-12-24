package otlp

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/monotelemetry/monotelemetry-go"
	logs "go.opentelemetry.io/proto/slim/otlp/logs/v1"
	"google.golang.org/grpc"
)

type Batch struct {
	queue  chan *logs.ResourceLogs
	done   chan struct{}
	mu     sync.Mutex
	closed bool
	err    error
}

func BatchHTTP(endpoint string, options ...HTTPOption) (*Batch, error) {
	send, err := httpSender(endpoint, options...)
	if err != nil {
		return nil, err
	}
	return newBatch(send), nil
}

func BatchGRPC(conn grpc.ClientConnInterface) *Batch {
	return newBatch(grpcSender(conn))
}

func newBatch(send sender) *Batch {
	b := &Batch{queue: make(chan *logs.ResourceLogs, 1024), done: make(chan struct{})}
	go b.run(send)
	return b
}

func (b *Batch) Emit(ctx context.Context, r mtel.Record) error {
	msg, err := encode(ctx, r)
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return errors.New("otlp: batch closed")
	}
	select {
	case b.queue <- msg:
		return nil
	default:
		return errors.New("otlp: queue full")
	}
}

func (b *Batch) Shutdown(ctx context.Context) error {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.queue)
	}
	b.mu.Unlock()
	select {
	case <-b.done:
		return b.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *Batch) run(send sender) {
	defer close(b.done)
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	records := make([]*logs.ResourceLogs, 0, 128)
	for {
		var closed bool
		select {
		case msg, ok := <-b.queue:
			closed = !ok
			if ok {
				records = append(records, msg)
				if len(records) < cap(records) {
					continue
				}
			}
		case <-tick.C:
		}
		if len(records) > 0 {
			if err := send.export(context.Background(), records); err != nil && b.err == nil {
				b.err = err
			}
			clear(records)
			records = records[:0]
		}
		if closed {
			return
		}
	}
}

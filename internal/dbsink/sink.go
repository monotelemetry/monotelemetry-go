package dbsink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
	"go.opentelemetry.io/otel/trace"
)

type Batch [][]byte

func (b Batch) NDJSON() []byte {
	var data bytes.Buffer
	for _, row := range b {
		data.Write(row)
		data.WriteByte('\n')
	}
	return data.Bytes()
}

type writeError struct {
	backend string
	cause   error
	count   int
}

func (e *writeError) Error() string {
	return fmt.Sprintf("%s: batch write failed (unconfirmed events: %d)", e.backend, e.count)
}

func (e *writeError) Unwrap() error {
	return e.cause
}

type Sink struct {
	queue    chan []byte
	flush    chan barrier
	done     chan struct{}
	mu       sync.Mutex
	closed   bool
	buffered int
	err      *writeError
}

type barrier struct {
	result   chan error
	canceled <-chan struct{}
}

func New(backend string, write func(context.Context, Batch) error) *Sink {
	s := &Sink{
		queue: make(chan []byte, 1024),
		flush: make(chan barrier),
		done:  make(chan struct{}),
	}
	go s.run(backend, write)
	return s
}

const (
	maxBatchBytes = 4 << 20
	maxQueueBytes = 16 << 20
)

var errClosed = errors.New("mtel: database sink closed")
var errFull = errors.New("mtel: database queue full")

func (s *Sink) Emit(ctx context.Context, r mtel.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Time.IsZero() {
		r.Time = time.Now()
	}
	r.Time = r.Time.UTC()
	if r.Source == nil {
		r.Source = map[string]string{}
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		fields := map[string]string{"trace_id": sc.TraceID().String(), "span_id": sc.SpanID().String()}
		maps.Copy(fields, r.Context)
		r.Context = fields
	} else if r.Context == nil {
		r.Context = map[string]string{}
	}
	if r.Body == nil {
		r.Body = mtel.Fields{}
	}
	row, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if len(row)+1 > maxBatchBytes {
		return fmt.Errorf("mtel: encoded database row exceeds %d bytes", maxBatchBytes-1)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.buffered+len(row)+1 > maxQueueBytes {
		return errFull
	}
	select {
	case s.queue <- row:
		s.buffered += len(row) + 1
		return nil
	default:
		return errFull
	}
}

func (s *Sink) Flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return errClosed
	}
	b := barrier{result: make(chan error), canceled: ctx.Done()}
	select {
	case s.flush <- b:
	case <-s.done:
		return errClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-b.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Sink) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.queue)
	}
	s.mu.Unlock()
	select {
	case <-s.done:
		return s.failure()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Sink) failure() error {
	if s.err != nil {
		return s.err
	}
	return nil
}

func (s *Sink) run(backend string, write func(context.Context, Batch) error) {
	defer close(s.done)
	ctx := context.WithValue(context.Background(), bridge.Suppress{}, true)
	rows := make(Batch, 0, 128)
	size := 0
	var timer <-chan time.Time
	flush := func() {
		if len(rows) == 0 {
			return
		}
		timer = nil
		target, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := write(target, rows)
		cancel()
		if err != nil {
			if s.err == nil {
				s.err = &writeError{backend: backend, cause: err}
			}
			s.err.count += len(rows)
		}
		clear(rows)
		rows = rows[:0]
		s.mu.Lock()
		s.buffered -= size
		s.mu.Unlock()
		size = 0
	}
	add := func(row []byte) {
		if size+len(row)+1 > maxBatchBytes {
			flush()
		}
		if len(rows) == 0 {
			timer = time.After(200 * time.Millisecond)
		}
		rows = append(rows, row)
		size += len(row) + 1
		if len(rows) == cap(rows) {
			flush()
		}
	}
	for {
		select {
		case row, ok := <-s.queue:
			if !ok {
				flush()
				return
			}
			add(row)
		case <-timer:
			flush()
		case b := <-s.flush:
			for range len(s.queue) {
				add(<-s.queue)
			}
			flush()
			select {
			case b.result <- s.failure():
				s.err = nil
			case <-b.canceled:
			}
		}
	}
}

package dbsink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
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
	reason  string
	count   int
}

func (e *writeError) Error() string {
	return fmt.Sprintf("%s: %s (events: %d)", e.backend, e.reason, e.count)
}

func (e *writeError) Unwrap() error {
	return e.cause
}

type Sink struct {
	backend  string
	validate func([]byte) error
	queue    chan []byte
	flush    chan barrier
	done     chan struct{}
	mu       sync.Mutex
	closed   bool
	buffered int
	failures []*writeError
}

type barrier struct {
	result   chan error
	canceled <-chan struct{}
}

func New(backend string, write func(context.Context, Batch) error) *Sink {
	s := &Sink{
		backend: backend,
		queue:   make(chan []byte, 2048),
		flush:   make(chan barrier),
		done:    make(chan struct{}),
	}
	go s.run(write)
	return s
}

const (
	maxBatchBytes = 4 << 20
	maxQueueBytes = 16 << 20
)

var errClosed = errors.New("mtel: database sink closed")
var errFull = errors.New("mtel: database queue full")

func (s *Sink) Emit(ctx context.Context, r mtel.Record) (err error) {
	defer func() {
		if err != nil {
			s.mu.Lock()
			if !s.closed {
				reason := "invalid or oversized event"
				switch err {
				case errFull:
					reason = "queue full"
				case context.Canceled, context.DeadlineExceeded:
					reason = "context canceled or expired"
				}
				s.recordFailure(err, reason, 1)
				if _, native := ctx.Value(bridge.Suppress{}).(bridge.NativeEvent); native {
					err = nil
				}
			}
			s.mu.Unlock()
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Time.IsZero() {
		r.Time = time.Now()
	}
	r.Time = r.Time.UTC()
	if r.Source == nil {
		r.Source = mtel.Fields{}
	}
	if r.Context == nil {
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
	if s.validate != nil {
		if err := s.validate(row); err != nil {
			return err
		}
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

func (s *Sink) recordFailure(err error, reason string, count int) {
	for _, failure := range s.failures {
		if failure.reason == reason {
			failure.count += count
			return
		}
	}
	s.failures = append(s.failures, &writeError{backend: s.backend, cause: err, reason: reason, count: count})
}

func (s *Sink) failure() error {
	var errs []error
	for _, failure := range s.failures {
		errs = append(errs, failure)
	}
	return errors.Join(errs...)
}

func writeReason(err error) string {
	var state interface{ SQLState() string }
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "write timed out"
	case errors.Is(err, context.Canceled):
		return "write canceled"
	case errors.As(err, &state):
		switch state.SQLState() {
		case "42P01":
			return "table does not exist, SQLSTATE 42P01"
		case "42703":
			return "column does not exist, SQLSTATE 42703"
		case "42501":
			return "permission denied, SQLSTATE 42501"
		}
	case err.Error() == "sql: database is closed":
		return "database is closed"
	}
	return "write unconfirmed"
}

func (s *Sink) run(write func(context.Context, Batch) error) {
	defer close(s.done)
	ctx := context.WithValue(context.Background(), bridge.Suppress{}, true)
	rows := make(Batch, 0, 256)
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
		var reason string
		if err != nil {
			reason = writeReason(err)
		}
		s.mu.Lock()
		if err != nil {
			s.recordFailure(err, reason, len(rows))
		}
		s.buffered -= size
		s.mu.Unlock()
		clear(rows)
		rows = rows[:0]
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
			s.mu.Lock()
			select {
			case b.result <- s.failure():
				s.failures = nil
			case <-b.canceled:
			}
			s.mu.Unlock()
		}
	}
}

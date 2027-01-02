package dbsink

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/internal/bridge"
)

type Options struct {
	AutoCreateTable  bool
	MaxQueueSize     int
	MaxBufferedBytes int
}

type Batch [][]byte

func (b Batch) NDJSON() []byte {
	var data bytes.Buffer
	for _, row := range b {
		data.Write(row)
		data.WriteByte('\n')
	}
	return data.Bytes()
}

type owners = bridge.Owners

type sink struct {
	owners
	backend  string
	validate func([]byte) string
	queue    chan []byte
	flush    chan chan struct{}
	done     chan struct{}
	mu       sync.Mutex
	closed   bool
	pending  int
	buffered int
	maxBytes int
}

func New(ctx context.Context, backend string, config Options, setup func(context.Context) error, validate func([]byte) string, write func(context.Context, Batch) error) (batch.Sink, error) {
	if config.MaxQueueSize < 0 || config.MaxBufferedBytes < 0 {
		return nil, errors.New("mtel: negative queue limit")
	}
	if config.MaxQueueSize == 0 {
		config.MaxQueueSize = 8192
	}
	if config.MaxBufferedBytes == 0 {
		config.MaxBufferedBytes = 16 << 20
	}
	if config.AutoCreateTable {
		if err := setup(context.WithValue(ctx, bridge.Suppress{}, true)); err != nil {
			return nil, err
		}
	}
	s := &sink{
		validate: validate,
		backend:  backend,
		queue:    make(chan []byte, config.MaxQueueSize),
		maxBytes: config.MaxBufferedBytes,
		flush:    make(chan chan struct{}),
		done:     make(chan struct{}),
	}
	go s.run(write)
	return s, nil
}

const targetBatchBytes = 4 << 20

// Emit queues a JSON record without waiting for the database. A full queue drops the new record.
func (s *sink) Emit(_ context.Context, r mtel.Record) {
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
	row, err := bridge.Marshal(r)
	if err != nil {
		r.Body = bridge.EncodeFields(s.backend, r.Body)
		r.Source = bridge.EncodeFields(s.backend, r.Source)
		row, err = bridge.Marshal(r)
	}
	if err != nil {
		bridge.Warn(s.backend + " dropped an event because JSON encoding failed")
		return
	}
	size := len(row) + 1
	if size > s.maxBytes {
		bridge.Warn(s.backend + " dropped an oversized event (byte limit)")
		return
	}
	if s.validate != nil {
		if reason := s.validate(row); reason != "" {
			bridge.Warn(s.backend + " dropped an invalid event (" + reason + ")")
			return
		}
	}

	s.mu.Lock()
	var reason string
	switch {
	case s.closed:
		reason = "the sink is closed"
	case s.buffered > s.maxBytes-size:
		reason = "the queue is full (byte limit)"
	case s.pending >= cap(s.queue):
		reason = "the queue is full (row limit)"
	default:
		s.pending++
		s.buffered += size
		s.queue <- row
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	bridge.Warn(s.backend + " dropped an event because " + reason)
}

// Flush waits for pending writes or context cancellation. The sink remains open.
func (s *sink) Flush(ctx context.Context) error {
	done := make(chan struct{})
	select {
	case s.flush <- done:
	case <-s.done:
		return nil
	case <-ctx.Done():
		bridge.Warn(s.backend + " stopped waiting for pending writes (" + ctx.Err().Error() + ")")
		return ctx.Err()
	}
	select {
	case <-done:
	case <-ctx.Done():
		bridge.Warn(s.backend + " stopped waiting for pending writes (" + ctx.Err().Error() + ")")
		return ctx.Err()
	}
	return nil
}

// Shutdown stops accepting records and waits for the writer to drain or ctx to end. The caller owns the database connection.
func (s *sink) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.queue)
	}
	s.mu.Unlock()
	select {
	case <-s.done:
	case <-ctx.Done():
		bridge.Warn(s.backend + " stopped waiting for shutdown (" + ctx.Err().Error() + ")")
		return ctx.Err()
	}
	return nil
}

type Rejection string

func (r Rejection) Error() string { return string(r) }

func writeReason(err error) string {
	var rejection Rejection
	var state interface{ SQLState() string }
	switch {
	case errors.As(err, &rejection):
		return string(rejection)
	case errors.Is(err, context.DeadlineExceeded):
		return "write timed out"
	case errors.Is(err, context.Canceled):
		return "write canceled"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection refused"
	case errors.As(err, &state):
		switch state.SQLState() {
		case "40001":
			return "serialization failure after retries, SQLSTATE 40001"
		case "40P01":
			return "deadlock after retries, SQLSTATE 40P01"
		case "42P01":
			return "table does not exist, SQLSTATE 42P01"
		case "42703":
			return "column does not exist, SQLSTATE 42703"
		case "42501":
			return "permission denied, SQLSTATE 42501"
		}
	default:
		message, _ := bridge.ErrorText(err).(string)
		if strings.HasPrefix(message, "Catalog Error: Table with name ") && strings.Contains(message, "does not exist") {
			return "table does not exist"
		}
		if message == "sql: database is closed" {
			return "database is closed"
		}
	}
	return ""
}

func (s *sink) run(write func(context.Context, Batch) error) {
	defer close(s.done)
	ctx := context.WithValue(context.Background(), bridge.Suppress{}, true)
	rows := make(Batch, 0, min(256, cap(s.queue)))
	size := 0
	var timer <-chan time.Time
	send := func() {
		target, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := write(target, rows); err != nil {
			message := s.backend + " batch write failed"
			if reason := writeReason(err); reason != "" {
				message += " (" + reason + ")"
			}
			bridge.WarnBatch(message, len(rows))
		}
	}
	flush := func() {
		if len(rows) == 0 {
			return
		}
		timer = nil
		send()
		s.mu.Lock()
		s.pending -= len(rows)
		s.buffered -= size
		s.mu.Unlock()
		clear(rows)
		rows = rows[:0]
		size = 0
	}
	add := func(row []byte) {
		if len(rows) > 0 && size+len(row)+1 > targetBatchBytes {
			flush()
		}
		if len(rows) == 0 {
			timer = time.After(200 * time.Millisecond)
		}
		rows = append(rows, row)
		size += len(row) + 1
		if len(rows) == cap(rows) || size >= targetBatchBytes {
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
		case done := <-s.flush:
			for range len(s.queue) {
				add(<-s.queue)
			}
			flush()
			close(done)
		}
	}
}

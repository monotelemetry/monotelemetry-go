package dbsink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"syscall"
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

type Sink struct {
	backend  string
	validate func([]byte) error
	queue    chan []byte
	flush    chan chan struct{}
	done     chan struct{}
	mu       sync.Mutex
	closed   bool
	buffered int
}

func New(backend string, write func(context.Context, Batch) error) *Sink {
	s := &Sink{
		backend: backend,
		queue:   make(chan []byte, 2048),
		flush:   make(chan chan struct{}),
		done:    make(chan struct{}),
	}
	go s.run(write)
	return s
}

const (
	maxBatchBytes = 4 << 20
	maxQueueBytes = 16 << 20
)

func (s *Sink) Emit(_ context.Context, r mtel.Record) error {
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
	if err != nil || len(row)+1 > maxBatchBytes || s.validate != nil && s.validate(row) != nil {
		bridge.Warn(s.backend + " dropped an invalid or oversized event")
		return nil
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		bridge.Warn(s.backend + " dropped an event because the sink is closed")
		return nil
	}
	if s.buffered+len(row)+1 <= maxQueueBytes {
		select {
		case s.queue <- row:
			s.buffered += len(row) + 1
			s.mu.Unlock()
			return nil
		default:
		}
	}
	s.mu.Unlock()
	bridge.Warn(s.backend + " dropped an event because the queue is full")
	return nil
}

func (s *Sink) Flush(ctx context.Context) {
	done := make(chan struct{})
	select {
	case s.flush <- done:
	case <-s.done:
		return
	case <-ctx.Done():
		bridge.Warn(s.backend + " stopped waiting for pending writes (" + ctx.Err().Error() + ")")
		return
	}
	select {
	case <-done:
	case <-ctx.Done():
		bridge.Warn(s.backend + " stopped waiting for pending writes (" + ctx.Err().Error() + ")")
	}
}

func (s *Sink) Shutdown(ctx context.Context) {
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
	}
}

func writeReason(err error) string {
	var state interface{ SQLState() string }
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "write timed out"
	case errors.Is(err, context.Canceled):
		return "write canceled"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection refused"
	case errors.As(err, &state):
		switch state.SQLState() {
		case "42P01":
			return "table does not exist, SQLSTATE 42P01"
		case "42703":
			return "column does not exist, SQLSTATE 42703"
		case "42501":
			return "permission denied, SQLSTATE 42501"
		}
	case strings.HasPrefix(err.Error(), "Catalog Error: Table with name ") && strings.Contains(err.Error(), "does not exist"):
		return "table does not exist"
	case err.Error() == "sql: database is closed":
		return "database is closed"
	}
	return ""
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
		if err != nil {
			message := s.backend + " batch write failed"
			if reason := writeReason(err); reason != "" {
				message += " (" + reason + ")"
			}
			bridge.Warn(message)
		}
		s.mu.Lock()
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
		case done := <-s.flush:
			for range len(s.queue) {
				add(<-s.queue)
			}
			flush()
			close(done)
		}
	}
}

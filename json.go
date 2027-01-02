package mtel

import (
	"context"
	"io"
	"os"
	"sync"
	"time"

	"go.monotelemetry.io/mtel/internal/bridge"
)

// JSONSink writes one complete event per line as JSON. Share one sink across
// goroutines that write to the same destination. Do not copy it after first use.
type JSONSink struct {
	// Writer defaults to os.Stdout. The caller owns it and must not change it during use.
	Writer io.Writer
	mu     sync.Mutex
}

// Emit serializes a record before writing it synchronously. Failures are reported on standard error.
func (s *JSONSink) Emit(_ context.Context, r Record) {
	if r.Time.IsZero() {
		r.Time = time.Now()
	}
	r.Time = r.Time.UTC()
	if r.Body == nil {
		r.Body = Fields{}
	}
	if r.Source == nil {
		r.Source = Fields{}
	}
	if r.Context == nil {
		r.Context = map[string]string{}
	}
	row, err := bridge.Marshal(r)
	if err != nil {
		r.Body = bridge.EncodeFields("JSONSink", r.Body)
		r.Source = bridge.EncodeFields("JSONSink", r.Source)
		row, err = bridge.Marshal(r)
	}
	if err != nil {
		bridge.Warn("JSONSink dropped an event because JSON encoding failed")
		return
	}
	line := append(row, '\n')
	w := s.Writer
	if w == nil {
		w = os.Stdout
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if n, err := w.Write(line); err != nil || n != len(line) {
		bridge.Warn("JSONSink write failed")
	}
}

// Flush flushes a buffered writer that provides Flush() error. It never closes the writer.
func (s *JSONSink) Flush(_ context.Context) {
	if w, ok := s.Writer.(interface{ Flush() error }); ok {
		s.mu.Lock()
		defer s.mu.Unlock()
		if w.Flush() != nil {
			bridge.Warn("JSONSink flush failed")
		}
	}
}

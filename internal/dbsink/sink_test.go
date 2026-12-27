package dbsink

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/testutil"
)

func TestPendingLimitAndFailedWrites(t *testing.T) {
	if msg, parent := testutil.RunIsolated(t); parent {
		for _, detail := range []string{"queue is full (row limit)", "queue is full (byte limit)", "sink is closed", "batch write failed", "batch size: 1", "oversized event"} {
			if strings.Count(msg, detail) != 1 {
				t.Fatalf("expected one %q in %q", detail, msg)
			}
		}
		if strings.Contains(msg, "private") {
			t.Fatalf("unexpected diagnostics %q", msg)
		}
		return
	}
	for _, config := range []QueueConfig{{MaxQueueSize: 1}, {MaxBufferedBytes: 240}} {
		start, resume := make(chan struct{}), make(chan struct{})
		attempted := 0
		s, err := New("test", config, func(_ context.Context, batch Batch) error {
			if attempted == 0 {
				close(start)
				<-resume
			}
			attempted += len(batch)
			return errors.New("private details")
		})
		if err != nil {
			t.Fatal(err)
		}
		send := func() {
			s.Emit(t.Context(), mtel.Record{Name: "event"})
		}
		send()
		<-start
		send()
		send()
		close(resume)
		s.Flush(t.Context())
		send()
		s.Shutdown(t.Context())
		send()
		if attempted != 3 {
			t.Fatalf("expected three attempts, got %d", attempted)
		}
	}
	s, err := New("test", QueueConfig{MaxBufferedBytes: 120}, func(context.Context, Batch) error {
		t.Error("oversized event reached writer")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	s.Emit(t.Context(), mtel.Record{Name: strings.Repeat("x", 121)})
	s.Shutdown(t.Context())
}

func TestWriterPanicDoesNotStopDelivery(t *testing.T) {
	if msg, parent := testutil.RunIsolated(t); parent {
		if strings.Count(msg, "writer panicked") != 1 || strings.Contains(msg, "private") {
			t.Fatalf("unexpected diagnostics %q", msg)
		}
		return
	}
	var calls int
	s, err := New("test", QueueConfig{}, func(context.Context, Batch) error {
		calls++
		if calls == 1 {
			panic("private details")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	s.Emit(t.Context(), mtel.Record{Name: "first"})
	s.Flush(t.Context())
	s.Emit(t.Context(), mtel.Record{Name: "second"})
	s.Shutdown(t.Context())
	if calls != 2 {
		t.Fatalf("expected two attempts, got %d", calls)
	}
}

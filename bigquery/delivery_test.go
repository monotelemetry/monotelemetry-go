package bigquery_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/bigquery"
	"go.monotelemetry.io/mtel/internal/testutil"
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
	for _, config := range []bigquery.Options{{MaxQueueSize: 1}, {MaxBufferedBytes: 240}} {
		start, resume := make(chan struct{}), make(chan struct{})
		attempted := 0
		client := &http.Client{Transport: transport(func(req *http.Request) (*http.Response, error) {
			defer req.Body.Close()
			if attempted == 0 {
				close(start)
				<-resume
			}
			attempted++
			return nil, errors.New("private details")
		})}
		s, err := bigquery.NewWithOptions(t.Context(), client, "demo-project.app.events", config)
		if err != nil {
			t.Fatal(err)
		}
		send := func() {
			s.Emit(t.Context(), mtel.Record{Time: time.Unix(0, 0), Name: "event"})
		}
		send()
		select {
		case <-start:
		case <-time.After(5 * time.Second):
			close(resume)
			s.Shutdown(t.Context())
			t.Fatal("first write did not reach the transport")
		}
		send()
		send()
		close(resume)
		s.Flush(t.Context())
		send()
		s.Shutdown(t.Context())
		send()
		want := 3
		if config.MaxQueueSize == 1 {
			want = 2
		}
		if attempted != want {
			t.Fatalf("expected %d attempts, got %d", want, attempted)
		}
	}
	client := &http.Client{Transport: transport(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		t.Error("oversized event reached writer")
		return nil, errors.New("unexpected write")
	})}
	s, err := bigquery.NewWithOptions(t.Context(), client, "demo-project.app.events", bigquery.Options{MaxBufferedBytes: 120})
	if err != nil {
		t.Fatal(err)
	}
	s.Emit(t.Context(), mtel.Record{Name: strings.Repeat("x", 121)})
	s.Shutdown(t.Context())
}

func TestWriteErrorDoesNotStopDelivery(t *testing.T) {
	if msg, parent := testutil.RunIsolated(t); parent {
		if strings.Count(msg, "batch write failed") != 1 || strings.Contains(msg, "private") {
			t.Fatalf("unexpected diagnostics %q", msg)
		}
		return
	}
	var calls int
	s, err := bigquery.New(&http.Client{Transport: transport(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		calls++
		if calls == 1 {
			return nil, errors.New("private details")
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})}, "demo-project.app.events")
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

func TestMixedDatabaseErrorsReportedOnce(t *testing.T) {
	if msg, parent := testutil.RunIsolated(t); parent {
		if strings.Count(msg, "JSON encoding failed") != 1 || strings.Count(msg, "write timed out") != 1 {
			t.Fatalf("unexpected diagnostics %q", msg)
		}
		return
	}

	sink, err := bigquery.New(&http.Client{Transport: transport(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		return nil, context.DeadlineExceeded
	})}, "demo-project.app.events")
	if err != nil {
		t.Fatal(err)
	}
	app := mtel.New(nil, sink)
	ctx := t.Context()
	app.Event(ctx, "invalid", mtel.Fields{"data": make(chan int)})
	app.Event(ctx, "valid", nil)
	app.Event(ctx, "invalid", mtel.Fields{"data": make(chan int)})
	app.Flush(ctx)
	app.Shutdown(ctx)
}

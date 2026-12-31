package aggregate_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"testing"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/aggregate"
)

func TestFilteredAndFailedSamples(t *testing.T) {
	var hits []uint64
	sink := mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		hits = append(hits, r.Body["hits"].(uint64))
	})
	enabled := false
	app := mtel.New(nil, mtel.FilterByName(sink, func(string) bool { return enabled }))
	ctx := t.Context()
	defer app.Shutdown(ctx)

	var tracker aggregate.Tracker[uint64]
	first := tracker.Sample(func() uint64 { return 100 })
	if first.Current != 100 || first.Interval != nil {
		t.Fatalf("unexpected first reading: %+v", first)
	}
	report := func(current uint64) {
		reading := tracker.Sample(func() uint64 { return current })
		interval := reading.Interval
		app.Event(ctx, "cache.activity", mtel.Fields{
			"interval_s": interval.Elapsed.Seconds(),
			"hits":       interval.Delta(func(n uint64) uint64 { return n }),
		})
	}
	report(112)
	enabled = true
	offline := errors.New("offline")
	if _, err := tracker.TrySample(func() (uint64, error) { return 0, offline }); err != offline {
		t.Fatalf("unexpected error: %v", err)
	}
	report(115)
	report(2)
	if !slices.Equal(hits, []uint64{3, 2}) {
		t.Fatalf("recorded hits: %v", hits)
	}
}

func TestConcurrentSamples(t *testing.T) {
	var tracker aggregate.Tracker[uint64]
	var total uint64
	tracker.Sample(func() uint64 { return total })
	var group sync.WaitGroup
	for range 4 {
		group.Go(func() {
			for range 100 {
				reading := tracker.Sample(func() uint64 {
					total++
					runtime.Gosched()
					return total
				})
				if reading.Interval.Current != reading.Interval.Previous+1 {
					t.Errorf("out of order: %+v", reading.Interval)
				}
			}
		})
	}
	group.Wait()
}

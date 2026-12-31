package aggregate_test

import (
	"errors"
	"fmt"

	"go.monotelemetry.io/mtel/aggregate"
)

func ExampleTracker_Sample() {
	var uploads aggregate.Tracker[uint64]
	first := uploads.Sample(func() uint64 { return 10 })
	fmt.Println(first.Current, first.Interval == nil)
	// Output: 10 true
}

func ExampleTracker_TrySample() {
	var uploads aggregate.Tracker[uint64]
	uploads.Sample(func() uint64 { return 10 })
	_, err := uploads.TrySample(func() (uint64, error) { return 0, errors.New("offline") })
	next := uploads.Sample(func() uint64 { return 13 })
	fmt.Println(err, next.Interval.Previous)
	// Output: offline 10
}

func ExampleInterval_Delta() {
	type Stats struct{ Uploads, Bytes uint64 }
	var tracker aggregate.Tracker[Stats]
	tracker.Sample(func() Stats { return Stats{10, 2048} })
	next := tracker.Sample(func() Stats { return Stats{13, 512} })
	fmt.Println(next.Interval.Delta(func(s Stats) uint64 { return s.Uploads }))
	fmt.Println(next.Interval.Delta(func(s Stats) uint64 { return s.Bytes }))
	// Output:
	// 3
	// 512
}

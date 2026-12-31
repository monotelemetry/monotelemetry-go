// Package aggregate tracks successive snapshots before event filtering.
package aggregate

import (
	"sync"
	"time"
)

// Tracker records snapshots of one source. Its zero value is ready to use.
// A Tracker must not be copied after the first sample.
type Tracker[T any] struct {
	mu       sync.Mutex
	at       time.Time
	previous T
}

// Sample reads and stores a snapshot. Calls on one tracker are serialized,
// including the callback. The callback must not reenter the tracker.
// Each snapshot must stay unchanged even if it contains maps or pointers.
func (t *Tracker[T]) Sample(read func() T) Reading[T] {
	reading, _ := t.TrySample(func() (T, error) { return read(), nil })
	return reading
}

// TrySample works like Sample and preserves the last successful snapshot
// and its timestamp if read returns an error.
func (t *Tracker[T]) TrySample(read func() (T, error)) (Reading[T], error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	current, err := read()
	if err != nil {
		return Reading[T]{}, err
	}
	now := time.Now()
	reading := Reading[T]{Current: current}
	if !t.at.IsZero() {
		reading.Interval = &Interval[T]{
			Previous: t.previous,
			Current:  current,
			Elapsed:  now.Sub(t.at),
		}
	}
	t.previous, t.at = current, now
	return reading, nil
}

// Reading holds one successful sample.
type Reading[T any] struct {
	// Current holds the latest snapshot.
	Current T
	// Interval is nil on the first successful sample.
	Interval *Interval[T]
}

// Interval spans two successful samples from one tracker.
type Interval[T any] struct {
	// Previous holds the earlier snapshot.
	Previous T
	// Current holds the later snapshot.
	Current T
	// Elapsed measures the time between snapshots.
	Elapsed time.Duration
}

// Delta returns the increase in a cumulative counter. If the counter
// decreased, Delta treats it as a reset and returns its current value.
func (i *Interval[T]) Delta(field func(T) uint64) uint64 {
	current, previous := field(i.Current), field(i.Previous)
	if current < previous {
		return current
	}
	return current - previous
}

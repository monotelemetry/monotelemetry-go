// Package scopedb batches events for ScopeDB. Create the destination table before recording and shut down the emitter before closing the client.
package scopedb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"

	"go.monotelemetry.io/mtel/internal/dbsink"
)

// Sink queues events for ScopeDB. Emit enqueues a record, Flush waits for pending writes and Shutdown drains and stops the writer.
type Sink = dbsink.Sink

// QueueConfig limits queued events and buffered bytes. Zero selects 8,192 events and 16 MiB respectively. Negative limits are invalid.
type QueueConfig = dbsink.QueueConfig

// New creates a sink from a table append function that accepts newline-delimited JSON.
func New[T any](appendNDJSON func(context.Context, []byte) (T, error)) (*Sink, error) {
	return NewWithQueue(appendNDJSON, QueueConfig{})
}

// NewWithQueue creates a sink from a table append function that accepts newline-delimited JSON with explicit buffering limits.
func NewWithQueue[T any](appendNDJSON func(context.Context, []byte) (T, error), config QueueConfig) (*Sink, error) {
	if appendNDJSON == nil {
		return nil, errors.New("scopedb: missing table append method")
	}
	return dbsink.New("ScopeDB", config, func(ctx context.Context, rows dbsink.Batch) error {
		for i, row := range rows {
			if !largeNumber.Match(row) {
				continue
			}
			dec := json.NewDecoder(bytes.NewReader(row))
			dec.UseNumber()
			var event struct {
				Time    string            `json:"time"`
				Name    string            `json:"name"`
				Body    map[string]any    `json:"body"`
				Source  map[string]any    `json:"source"`
				Context map[string]string `json:"context"`
			}
			if err := dec.Decode(&event); err != nil {
				return err
			}
			quoteLargeIntegers(event.Body)
			quoteLargeIntegers(event.Source)
			data, err := json.Marshal(event)
			if err != nil {
				return err
			}
			rows[i] = data
		}
		_, err := appendNDJSON(ctx, rows.NDJSON())
		return err
	})
}

var largeNumber = regexp.MustCompile(`[0-9]{19}`)

func quoteLargeIntegers(value any) any {
	switch v := value.(type) {
	case json.Number:
		if _, err := v.Int64(); err != nil && !strings.ContainsAny(string(v), ".eE") {
			return string(v)
		}
	case map[string]any:
		for k, item := range v {
			v[k] = quoteLargeIntegers(item)
		}
	case []any:
		for i, item := range v {
			v[i] = quoteLargeIntegers(item)
		}
	}
	return value
}

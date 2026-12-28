// Package bigquery batches events for BigQuery. Create the destination table before recording and shut down the emitter before closing the client.
package bigquery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"go.monotelemetry.io/mtel/internal/bridge"
	"go.monotelemetry.io/mtel/internal/dbsink"
)

// Sink queues events for BigQuery. Emit enqueues a record, Flush waits for pending writes and Shutdown drains and stops the writer.
type Sink = dbsink.Sink

// QueueConfig limits queued events and buffered bytes. Zero selects 8,192 events and 16 MiB respectively. Negative limits are invalid.
type QueueConfig = dbsink.QueueConfig

var component = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// New creates a sink from an authorized HTTP client and a project.dataset.table name.
func New(client *http.Client, table string) (*Sink, error) {
	return NewWithQueue(client, table, QueueConfig{})
}

// NewWithQueue creates a sink from an authorized HTTP client and a project.dataset.table name with explicit buffering limits.
func NewWithQueue(client *http.Client, table string, config QueueConfig) (*Sink, error) {
	if client == nil {
		return nil, errors.New("bigquery: missing authorized HTTP client")
	}
	parts := strings.Split(table, ".")
	if len(parts) != 3 || !component.MatchString(parts[0]) || !component.MatchString(parts[1]) || !component.MatchString(parts[2]) {
		return nil, errors.New("bigquery: expected project.dataset.table")
	}
	url := fmt.Sprintf("https://bigquery.googleapis.com/bigquery/v2/projects/%s/datasets/%s/tables/%s/insertAll", parts[0], parts[1], parts[2])
	transport := *client
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return dbsink.New("BigQuery", config, func(ctx context.Context, batch dbsink.Batch) error {
		type fields struct {
			Time    string `json:"time"`
			Name    string `json:"name"`
			Body    string `json:"body"`
			Source  string `json:"source"`
			Context string `json:"context"`
		}
		type row struct {
			JSON fields `json:"json"`
		}
		const limit = 9_500_000
		const prefix = `{"rows":[`
		const suffix = `]}`
		var payload []byte
		for _, data := range batch {
			var event struct {
				Time                  time.Time
				Name                  string
				Body, Source, Context json.RawMessage
			}
			if err := json.Unmarshal(data, &event); err != nil {
				return err
			}
			encoded, err := json.Marshal(row{JSON: fields{
				Time:    event.Time.UTC().Truncate(time.Microsecond).Format(time.RFC3339Nano),
				Name:    event.Name,
				Body:    string(event.Body),
				Source:  string(event.Source),
				Context: string(event.Context),
			}})
			if err != nil {
				return err
			}
			if len(prefix)+len(encoded)+len(suffix) > limit {
				bridge.Warn("BigQuery dropped an oversized event (row limit)")
				continue
			}
			if len(payload)+1+len(encoded)+len(suffix) > limit {
				if err := send(ctx, &transport, url, append(payload, suffix...)); err != nil {
					return err
				}
				payload = nil
			}
			if len(payload) == 0 {
				payload = append(payload, prefix...)
			} else {
				payload = append(payload, ',')
			}
			payload = append(payload, encoded...)
		}
		if len(payload) == 0 {
			return nil
		}
		return send(ctx, &transport, url, append(payload, suffix...))
	})
}

func send(ctx context.Context, transport *http.Client, url string, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := transport.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return dbsink.Rejection(fmt.Sprintf("rejected the batch (HTTP %d)", resp.StatusCode))
	}
	var result struct {
		Errors []json.RawMessage `json:"insertErrors"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 10<<20)).Decode(&result); err != nil {
		return err
	}
	if len(result.Errors) > 0 {
		return dbsink.Rejection("rejected one or more rows in the batch")
	}
	return nil
}

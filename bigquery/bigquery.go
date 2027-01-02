// Package bigquery batches events for BigQuery. Shut down the emitter before closing the client.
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

	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/internal/bridge"
	"go.monotelemetry.io/mtel/internal/dbsink"
)

var component = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// Options configures database sink setup and buffering. Zero selects the default for each limit.
// Constructors reject negative limits.
type Options struct {
	// AutoCreateTable creates a missing table during setup and leaves existing tables unchanged.
	// By default, the caller provisions the table before writing.
	AutoCreateTable bool
	// MaxQueueSize limits events waiting or being written. The default is 8,192.
	MaxQueueSize int
	// MaxBufferedBytes bounds pending data in bytes. The default is 16 MiB.
	MaxBufferedBytes int
}

// New creates a sink from an authorized HTTP client and a project.dataset.table name.
func New(client *http.Client, table string) (batch.Sink, error) {
	return NewWithOptions(context.Background(), client, table, Options{})
}

// NewWithOptions creates a sink from an authorized HTTP client and a project.dataset.table name.
// Setup errors are returned before the worker starts.
func NewWithOptions(ctx context.Context, client *http.Client, table string, config Options) (batch.Sink, error) {
	if client == nil {
		return nil, errors.New("bigquery: missing authorized HTTP client")
	}
	parts := strings.Split(table, ".")
	if len(parts) != 3 || !component.MatchString(parts[0]) || !component.MatchString(parts[1]) || !component.MatchString(parts[2]) {
		return nil, errors.New("bigquery: expected project.dataset.table")
	}
	tables := fmt.Sprintf("https://bigquery.googleapis.com/bigquery/v2/projects/%s/datasets/%s/tables", parts[0], parts[1])
	url := tables + "/" + parts[2] + "/insertAll"
	transport := *client
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	setup := func(ctx context.Context) error {
		body, err := json.Marshal(map[string]any{
			"tableReference": map[string]string{"projectId": parts[0], "datasetId": parts[1], "tableId": parts[2]},
			"description":    "One row per MonoTelemetry event",
			"schema": map[string]any{"fields": []map[string]string{
				{"name": "time", "type": "TIMESTAMP", "mode": "REQUIRED"},
				{"name": "name", "type": "STRING", "mode": "REQUIRED"},
				{"name": "body", "type": "JSON", "mode": "REQUIRED"},
				{"name": "source", "type": "JSON", "mode": "REQUIRED"},
				{"name": "context", "type": "JSON", "mode": "REQUIRED"},
			}},
			"timePartitioning": map[string]string{"type": "DAY", "field": "time"},
			"clustering":       map[string][]string{"fields": {"name"}},
		})
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, tables, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := transport.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusConflict && (resp.StatusCode < 200 || resp.StatusCode >= 300) {
			return fmt.Errorf("bigquery: table creation failed (HTTP %d)", resp.StatusCode)
		}
		return nil
	}
	return dbsink.New(ctx, "BigQuery", dbsink.Options(config), setup, nil, func(ctx context.Context, batch dbsink.Batch) error {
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

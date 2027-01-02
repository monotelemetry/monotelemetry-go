// Package scopedb batches events for ScopeDB. Shut down the emitter before closing the client.
package scopedb

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"regexp"
	"strings"

	driver "github.com/scopedb/goscopedb"
	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/internal/dbsink"
)

//go:embed catalog.json
var schema []byte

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

// New creates a sink for a ScopeDB table.
func New(table *driver.Table) (batch.Sink, error) {
	return NewWithOptions(context.Background(), table, Options{})
}

// NewWithOptions creates a sink for a ScopeDB table.
// Setup errors are returned before the worker starts.
func NewWithOptions(ctx context.Context, table *driver.Table, config Options) (batch.Sink, error) {
	if table == nil || table.Name == "" {
		return nil, errors.New("scopedb: missing table")
	}
	target := *table
	setup := func(ctx context.Context) error {
		catalog := target.Catalog().Raw()
		var definition map[string]json.RawMessage
		if err := json.Unmarshal(schema, &definition); err != nil {
			return err
		}
		name, err := json.Marshal(target.Name)
		if err != nil {
			return err
		}
		definition["name"] = name
		data, err := json.Marshal(definition)
		if err != nil {
			return err
		}
		for attempt := 0; ; attempt++ {
			if _, err := catalog.Get(ctx); err == nil {
				return nil
			} else if failure, ok := errors.AsType[*driver.Error](err); !ok || failure.HTTPStatus != 404 || failure.Code != "not_found" {
				return err
			}
			if attempt == 3 {
				return errors.New("scopedb: catalog changed during table creation")
			}
			plan, err := catalog.Apply(ctx, data, driver.CatalogOptions{DryRun: true})
			if err != nil {
				return err
			}
			if !bytes.Equal(plan.Before, []byte("null")) {
				return nil
			}
			var after struct{ Name string }
			if plan.Destructive || json.Unmarshal(plan.After, &after) != nil || after.Name != target.Name || plan.Version == "" {
				return errors.New("scopedb: unexpected table creation plan")
			}
			_, err = catalog.Apply(ctx, data, driver.CatalogOptions{ExpectedVersion: plan.Version})
			if err == nil {
				return nil
			}
			failure, ok := errors.AsType[*driver.Error](err)
			if !ok || failure.HTTPStatus != 412 || failure.Code != "precondition_failed" || failure.CatalogOutcome != driver.CatalogMutationRejected {
				return err
			}
		}
	}
	return dbsink.New(ctx, "ScopeDB", dbsink.Options(config), setup, nil, func(ctx context.Context, rows dbsink.Batch) error {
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
		_, err := target.AppendNDJSON(ctx, rows.NDJSON())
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

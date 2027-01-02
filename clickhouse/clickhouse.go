// Package clickhouse batches events for ClickHouse. Shut down the emitter before closing the client.
package clickhouse

import (
	"bytes"
	"context"
	_ "embed"
	"errors"
	"io"
	"strings"

	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/internal/dbsink"
)

// Client accepts bulk inserts in the format requested by the sink.
type Client interface {
	// InsertFormat executes query using the encoded rows in data.
	InsertFormat(ctx context.Context, format, query string, data io.Reader) error
}

//go:embed schema.sql
var schema string

// New creates a sink from a ClickHouse client and a table or database.table name.
func New(conn Client, table string) (batch.Sink, error) {
	return NewWithOptions(context.Background(), conn, table, batch.Options{})
}

// NewWithOptions creates a sink from a ClickHouse client and a table or database.table name.
// AutoCreateTable requires conn to implement Exec(context.Context, string, ...any) error.
// A missing Exec method or setup failure returns an error before the worker starts.
func NewWithOptions(ctx context.Context, conn Client, table string, config batch.Options) (batch.Sink, error) {
	if conn == nil {
		return nil, errors.New("clickhouse: missing database connection")
	}
	if !dbsink.ValidTable(table, 2) {
		return nil, errors.New("clickhouse: invalid table name")
	}
	table = "`" + strings.ReplaceAll(table, ".", "`.`") + "`"
	query := "INSERT INTO " + table + ` (time, name, body, source, context)
SETTINGS async_insert = 0,
    date_time_input_format = 'best_effort',
    date_time_overflow_behavior = 'throw',
    json_type_escape_dots_in_keys = 1,
    input_format_try_infer_dates = 0,
    input_format_try_infer_datetimes = 0,
    input_format_json_try_infer_numbers_from_strings = 0,
    input_format_json_read_bools_as_numbers = 0`
	setup := func(ctx context.Context) error {
		client, ok := conn.(interface {
			Exec(context.Context, string, ...any) error
		})
		if !ok {
			return errors.New("clickhouse: auto creation requires a client with Exec")
		}
		ddl := strings.Replace(schema, "CREATE TABLE events", "CREATE TABLE IF NOT EXISTS "+table, 1)
		return client.Exec(ctx, ddl)
	}
	return dbsink.New(ctx, "ClickHouse", config, setup, nil, func(ctx context.Context, rows dbsink.Batch) error {
		return conn.InsertFormat(ctx, "JSONEachRow", query, bytes.NewReader(rows.NDJSON()))
	})
}

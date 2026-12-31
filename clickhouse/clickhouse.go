// Package clickhouse batches events for ClickHouse. Create the destination table before recording and shut down the emitter before closing the client.
package clickhouse

import (
	"bytes"
	"context"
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

// New creates a sink from a ClickHouse client and a table or database.table name.
func New(conn Client, table string) (batch.Sink, error) {
	return NewWithQueue(conn, table, batch.QueueConfig{})
}

// NewWithQueue creates a sink from a ClickHouse client and a table or database.table name with explicit buffering limits.
func NewWithQueue(conn Client, table string, config batch.QueueConfig) (batch.Sink, error) {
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
	return dbsink.New("ClickHouse", config, nil, func(ctx context.Context, rows dbsink.Batch) error {
		return conn.InsertFormat(ctx, "JSONEachRow", query, bytes.NewReader(rows.NDJSON()))
	})
}

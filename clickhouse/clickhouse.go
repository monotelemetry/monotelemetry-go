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

// Client supports HTTP inserts and optional table creation.
type Client interface {
	// Exec runs the table definition only when AutoCreateTable is enabled.
	Exec(ctx context.Context, query string, args ...any) error
	// InsertFormat executes query using the encoded rows in data.
	InsertFormat(ctx context.Context, format, query string, data io.Reader) error
}

//go:embed schema.sql
var schema string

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

// New creates a sink from a ClickHouse client and a table or database.table name.
func New(conn Client, table string) (batch.Sink, error) {
	return NewWithOptions(context.Background(), conn, table, Options{})
}

// NewWithOptions creates a sink from a ClickHouse client and a table or database.table name.
// Setup errors are returned before the worker starts.
func NewWithOptions(ctx context.Context, conn Client, table string, config Options) (batch.Sink, error) {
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
		ddl := strings.Replace(schema, "CREATE TABLE events", "CREATE TABLE IF NOT EXISTS "+table, 1)
		return conn.Exec(ctx, ddl)
	}
	return dbsink.New(ctx, "ClickHouse", dbsink.Options(config), setup, nil, func(ctx context.Context, rows dbsink.Batch) error {
		return conn.InsertFormat(ctx, "JSONEachRow", query, bytes.NewReader(rows.NDJSON()))
	})
}

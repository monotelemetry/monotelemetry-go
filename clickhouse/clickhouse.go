package clickhouse

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"

	"github.com/monotelemetry/monotelemetry-go/internal/dbsink"
)

type Sink = dbsink.Sink
type QueueConfig = dbsink.QueueConfig

type Client interface {
	InsertFormat(ctx context.Context, format, query string, data io.Reader) error
}

func New(conn Client, table string) (*Sink, error) {
	return NewWithQueue(conn, table, QueueConfig{})
}

func NewWithQueue(conn Client, table string, config QueueConfig) (*Sink, error) {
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
	return dbsink.New("ClickHouse", config, func(ctx context.Context, rows dbsink.Batch) error {
		return conn.InsertFormat(ctx, "JSONEachRow", query, bytes.NewReader(rows.NDJSON()))
	})
}

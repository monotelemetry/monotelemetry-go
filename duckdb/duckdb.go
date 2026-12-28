// Package duckdb batches events for DuckDB. Create the destination table before recording and shut down the emitter before closing the client.
package duckdb

import (
	"database/sql"
	"errors"
	"strings"

	"go.monotelemetry.io/mtel/internal/dbsink"
)

// Sink queues events for DuckDB. Emit enqueues a record, Flush waits for pending writes and Shutdown drains and stops the writer.
type Sink = dbsink.Sink

// QueueConfig limits queued events and buffered bytes. Zero selects 8,192 events and 16 MiB respectively. Negative limits are invalid.
type QueueConfig = dbsink.QueueConfig

// New creates a sink from an open database and a table name.
func New(conn *sql.DB, table string) (*Sink, error) {
	return NewWithQueue(conn, table, QueueConfig{})
}

// NewWithQueue creates a sink from an open database and a table name with explicit buffering limits.
func NewWithQueue(conn *sql.DB, table string, config QueueConfig) (*Sink, error) {
	if conn == nil {
		return nil, errors.New("duckdb: missing database connection")
	}
	if !dbsink.ValidTable(table, 3) {
		return nil, errors.New("duckdb: invalid table name")
	}
	table = `"` + strings.ReplaceAll(table, ".", `"."`) + `"`
	query := `INSERT INTO ` + table + ` (time, name, body, source, context)
SELECT (value ->> 'time')::TIMESTAMP_NS, value ->> 'name',
       value -> 'body', value -> 'source', value -> 'context'
FROM json_each(?)`
	return dbsink.Insert("DuckDB", config, conn, query, nil)
}

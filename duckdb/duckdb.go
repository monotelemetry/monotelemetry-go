// Package duckdb batches events for DuckDB. Create the destination table before recording and shut down the emitter before closing the client.
package duckdb

import (
	"database/sql"
	"errors"
	"strings"

	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/internal/dbsink"
)

// New creates a sink from an open database and a table name.
func New(conn *sql.DB, table string) (batch.Sink, error) {
	return NewWithQueue(conn, table, batch.QueueConfig{})
}

// NewWithQueue creates a sink from an open database and a table name with explicit buffering limits.
func NewWithQueue(conn *sql.DB, table string, config batch.QueueConfig) (batch.Sink, error) {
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

// Package duckdb batches events for DuckDB. Shut down the emitter before closing the client.
package duckdb

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"strings"
	"time"

	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/internal/dbsink"
)

//go:embed schema.sql
var schema string

// Options configures database sink setup and buffering. Zero selects the default for each limit.
// Constructors reject negative limits.
type Options struct {
	// AutoCreateTable creates a missing table during setup and leaves existing tables unchanged.
	// By default, the caller provisions the table before writing. New DuckDB files need
	// storage_compatibility_version v1.5.0 or later for VARIANT columns.
	AutoCreateTable bool
	// MaxQueueSize limits events waiting or being written. The default is 8,192.
	MaxQueueSize int
	// MaxBufferedBytes bounds pending data in bytes. The default is 16 MiB.
	MaxBufferedBytes int
}

// New creates a sink from an open database and a table name.
func New(conn *sql.DB, table string) (batch.Sink, error) {
	return NewWithOptions(context.Background(), conn, table, Options{})
}

// NewWithOptions creates a sink from an open database and a table name.
// Setup errors are returned before the worker starts.
func NewWithOptions(ctx context.Context, conn *sql.DB, table string, config Options) (batch.Sink, error) {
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
	setup := func(ctx context.Context) error {
		probe := "SELECT * FROM " + table + " LIMIT 0"
		if _, err := conn.ExecContext(ctx, probe); err == nil {
			return nil
		}
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, strings.ReplaceAll(schema, "events", table)); err != nil {
			tx.Rollback()
			if !strings.Contains(err.Error(), "already exists") && !strings.Contains(err.Error(), "Catalog write-write conflict") {
				return err
			}
			for _, delay := range []time.Duration{0, 5, 10, 20, 40, 80, 160} {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(delay * time.Millisecond):
				}
				if _, probeErr := conn.ExecContext(ctx, probe); probeErr == nil {
					return nil
				}
			}
			return err
		}
		return tx.Commit()
	}
	return dbsink.Insert(ctx, "DuckDB", dbsink.Options(config), setup, conn, query, nil)
}

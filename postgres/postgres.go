// Package postgres batches events for PostgreSQL. Shut down the emitter before closing the client.
package postgres

import (
	"bytes"
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"strings"

	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/internal/dbsink"
)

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

// New creates a sink from an open database and a table name.
func New(db *sql.DB, table string) (batch.Sink, error) {
	return NewWithOptions(context.Background(), db, table, Options{})
}

// NewWithOptions creates a sink from an open database and a table name.
// Setup errors are returned before the worker starts.
func NewWithOptions(ctx context.Context, db *sql.DB, table string, config Options) (batch.Sink, error) {
	if db == nil {
		return nil, errors.New("postgres: missing database connection")
	}
	if !dbsink.ValidTable(table, 2) {
		return nil, errors.New("postgres: invalid table name")
	}
	for part := range strings.SplitSeq(table, ".") {
		if len(part) > 63 {
			return nil, errors.New("postgres: identifier too long")
		}
	}
	target := `"` + strings.ReplaceAll(table, ".", `"."`) + `"`
	query := `INSERT INTO ` + target + ` (time, name, body, source, context)
SELECT * FROM jsonb_to_recordset($1::jsonb) AS e(
  time timestamptz, name text, body jsonb, source jsonb, context jsonb)`
	setup := func(ctx context.Context) error {
		exists := func() (bool, error) {
			var found bool
			err := db.QueryRowContext(ctx, "SELECT to_regclass($1) IS NOT NULL", target).Scan(&found)
			return found, err
		}
		if found, err := exists(); err != nil || found {
			return err
		}
		_, err := db.ExecContext(ctx, strings.ReplaceAll(schema, "events", target))
		var state interface{ SQLState() string }
		if errors.As(err, &state) && (state.SQLState() == "42P07" || state.SQLState() == "23505") {
			if found, probeErr := exists(); probeErr == nil && found {
				return nil
			}
		}
		return err
	}
	return dbsink.Insert(ctx, "PostgreSQL", dbsink.Options(config), setup, db, query, validate)
}

func validate(row []byte) string {
	nul := []byte("\\u0000")
	if bytes.Contains(row, nul) && bytes.Contains(bytes.ReplaceAll(row, []byte("\\\\"), nil), nul) {
		return "NUL in JSON string"
	}
	return ""
}

// Package postgres batches events for PostgreSQL. Create the destination table before recording and shut down the emitter before closing the client.
package postgres

import (
	"bytes"
	"database/sql"
	"errors"
	"strings"

	"go.monotelemetry.io/mtel/internal/dbsink"
)

// Sink queues events for PostgreSQL. Emit enqueues a record, Flush waits for pending writes and Shutdown drains and stops the writer.
type Sink = dbsink.Sink

// QueueConfig limits queued events and buffered bytes. Zero selects 8,192 events and 16 MiB respectively. Negative limits are invalid.
type QueueConfig = dbsink.QueueConfig

// New creates a sink from an open database and a table name.
func New(db *sql.DB, table string) (*Sink, error) {
	return NewWithQueue(db, table, QueueConfig{})
}

// NewWithQueue creates a sink from an open database and a table name with explicit buffering limits.
func NewWithQueue(db *sql.DB, table string, config QueueConfig) (*Sink, error) {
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
	return dbsink.Insert("PostgreSQL", config, db, query, validate)
}

func validate(row []byte) string {
	nul := []byte("\\u0000")
	if bytes.Contains(row, nul) && bytes.Contains(bytes.ReplaceAll(row, []byte("\\\\"), nil), nul) {
		return "NUL in JSON string"
	}
	return ""
}

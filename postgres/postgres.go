package postgres

import (
	"bytes"
	"database/sql"
	"errors"
	"strings"

	"github.com/monotelemetry/monotelemetry-go/internal/dbsink"
)

type Sink = dbsink.Sink

func New(db *sql.DB, table string) (*Sink, error) {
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
	return dbsink.Insert("PostgreSQL", db, query, validate), nil
}

func validate(row []byte) error {
	nul := []byte("\\u0000")
	if bytes.Contains(row, nul) && bytes.Contains(bytes.ReplaceAll(row, []byte("\\\\"), nil), nul) {
		return errors.New("postgres: JSON strings cannot contain NUL")
	}
	return nil
}

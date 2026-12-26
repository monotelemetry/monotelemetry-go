package duckdb

import (
	"database/sql"
	"errors"
	"strings"

	"github.com/monotelemetry/monotelemetry-go/internal/dbsink"
)

type Sink = dbsink.Sink

func New(conn *sql.DB, table string) (*Sink, error) {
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
	return dbsink.Insert("DuckDB", conn, query, nil), nil
}

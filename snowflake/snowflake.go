// Package snowflake batches events for Snowflake. Shut down the emitter before closing the client.
package snowflake

import (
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

// New creates a sink from an open database and a table name.
func New(conn *sql.DB, table string) (batch.Sink, error) {
	return NewWithOptions(context.Background(), conn, table, batch.Options{})
}

// NewWithOptions creates a sink from an open database and a table name.
// Setup errors are returned before the worker starts.
func NewWithOptions(ctx context.Context, conn *sql.DB, table string, config batch.Options) (batch.Sink, error) {
	if conn == nil {
		return nil, errors.New("snowflake: missing database connection")
	}
	if !dbsink.ValidTable(table, 3) {
		return nil, errors.New("snowflake: invalid table name")
	}
	table = `"` + strings.ReplaceAll(strings.ToUpper(table), ".", `"."`) + `"`
	const insert = `INSERT INTO IDENTIFIER(?) (time, name, body, source, context)
SELECT TO_TIMESTAMP_NTZ(RTRIM(value:time::string, 'Z'), 'AUTO'),
       value:name::string, value:body, value:source, value:context
FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?)))`
	setup := func(ctx context.Context) error {
		ddl := strings.Replace(schema, "CREATE TABLE events", "CREATE TABLE IF NOT EXISTS IDENTIFIER(?)", 1)
		_, err := conn.ExecContext(ctx, ddl, table)
		return err
	}
	return dbsink.Insert(ctx, "Snowflake", config, setup, conn, insert, nil, table)
}

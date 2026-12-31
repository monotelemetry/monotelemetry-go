// Package snowflake batches events for Snowflake. Create the destination table before recording and shut down the emitter before closing the client.
package snowflake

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
	return dbsink.Insert("Snowflake", config, conn, insert, nil, table)
}

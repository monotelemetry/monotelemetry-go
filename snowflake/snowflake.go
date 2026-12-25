package snowflake

import (
	"database/sql"
	"errors"
	"strings"

	"github.com/monotelemetry/monotelemetry-go/internal/dbsink"
)

type Sink = dbsink.Sink

func New(conn *sql.DB, table string) (*Sink, error) {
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
	return dbsink.Insert("snowflake", conn, insert, nil, table), nil
}

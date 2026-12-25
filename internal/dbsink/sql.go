package dbsink

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strings"
)

var identifier = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z_0-9]*$`)

func ValidTable(table string, parts int) bool {
	for name := range strings.SplitSeq(table, ".") {
		if parts == 0 || !identifier.MatchString(name) {
			return false
		}
		parts--
	}
	return true
}

func Insert(backend string, conn *sql.DB, query string, validate func([]byte) error, args ...any) *Sink {
	s := New(backend, func(ctx context.Context, rows Batch) error {
		data := "[" + string(bytes.Join(rows, []byte(","))) + "]"
		result, err := conn.ExecContext(ctx, query, append(args, data)...)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count != int64(len(rows)) {
			return fmt.Errorf("mtel: inserted %d of %d events", count, len(rows))
		}
		return nil
	})
	s.validate = validate
	return s
}

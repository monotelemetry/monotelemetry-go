package dbsink

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"regexp"
	"strings"
	"time"

	"go.monotelemetry.io/mtel/batch"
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

func Insert(ctx context.Context, backend string, config batch.Options, setup func(context.Context) error, conn *sql.DB, query string, validate func([]byte) string, args ...any) (batch.Sink, error) {
	return New(ctx, backend, config, setup, validate, func(ctx context.Context, rows Batch) error {
		data := "[" + string(bytes.Join(rows, []byte(","))) + "]"
		params := append(args, data)
		result, err := conn.ExecContext(ctx, query, params...)
		for _, delay := range []time.Duration{50 * time.Millisecond, 200 * time.Millisecond} {
			var state interface{ SQLState() string }
			if backend != "PostgreSQL" || !errors.As(err, &state) || (state.SQLState() != "40001" && state.SQLState() != "40P01") {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
			result, err = conn.ExecContext(ctx, query, params...)
		}
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count != int64(len(rows)) {
			return Rejection("unexpected number of inserted rows")
		}
		return nil
	})
}

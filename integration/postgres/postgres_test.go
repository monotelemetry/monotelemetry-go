package postgres_test

import (
	"database/sql"
	"os"
	"strings"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/internal/testutil"
	"go.monotelemetry.io/mtel/postgres"
)

func TestPostgres(t *testing.T) {
	dsn := os.Getenv("MTEL_POSTGRES_URL")
	if dsn == "" {
		t.Skip("MTEL_POSTGRES_URL is unset")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	sink, err := postgres.NewWithOptions(t.Context(), db, "pg_temp.events", batch.Options{AutoCreateTable: true})
	if err != nil {
		t.Fatal(err)
	}
	emitter := mtel.New(mtel.Fields{"service": "test"}, sink)
	ctx := mtel.With(t.Context(), "user_id", "U7")
	emitter.Event(ctx, "comment.posted", mtel.Fields{"data": []any{true, nil, 42, "中文"}})
	emitter.Event(ctx, "index.raw", mtel.Fields{"files": []string{"a\x00b"}})
	emitter.Event(ctx, "index.finished", mtel.Fields{"text": "\\u0000"})
	emitter.Flush(t.Context())
	emitter.Shutdown(t.Context())
	if _, err := db.Exec("COMMENT ON TABLE pg_temp.events IS 'ours'"); err != nil {
		t.Fatal(err)
	}
	second, err := postgres.NewWithOptions(t.Context(), db, "pg_temp.events", batch.Options{AutoCreateTable: true})
	if err != nil {
		t.Fatal(err)
	}
	second.Shutdown(t.Context())
	var comment string
	var indexes int
	err = db.QueryRow(`SELECT obj_description('pg_temp.events'::regclass, 'pg_class'), count(*)
        FROM pg_index WHERE indrelid='pg_temp.events'::regclass`).Scan(&comment, &indexes)
	if err != nil || comment != "ours" || indexes != 2 {
		t.Fatalf("comment = %q, indexes = %d, err = %v", comment, indexes, err)
	}
	var value string
	if err := db.QueryRow("SELECT body->>'text' FROM events WHERE name='index.finished'").Scan(&value); err != nil || value != "\\u0000" {
		t.Fatalf("literal escape: %q: %v", value, err)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM events
        WHERE time > 'epoch' AND name='comment.posted' AND source->>'service'='test'
        AND context->>'user_id'='U7' AND body->'data'='[true,null,42,"中文"]'::jsonb`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("count %d: %v", count, err)
	}
}

func TestPostgresWriteErrors(t *testing.T) {
	dsn := os.Getenv("MTEL_POSTGRES_URL")
	if dsn == "" {
		t.Skip("MTEL_POSTGRES_URL is unset")
	}
	if msg, parent := testutil.RunIsolated(t); parent {

		if !strings.Contains(msg, "table does not exist") || !strings.Contains(msg, "42P01") || strings.Contains(msg, "private_events") || !strings.Contains(msg, "database is closed") {
			t.Fatalf("unexpected diagnostics %q", msg)
		}
		return
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sink, err := postgres.New(db, "pg_temp.private_events")
	if err != nil {
		t.Fatal(err)
	}
	app := mtel.New(mtel.Fields{"service": "test"}, sink)
	app.Event(t.Context(), "comment.posted", nil)
	app.Flush(t.Context())
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	app.Event(t.Context(), "comment.posted", nil)
	app.Shutdown(t.Context())
}

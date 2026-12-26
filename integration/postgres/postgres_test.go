package postgres_test

import (
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/postgres"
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
	ddl, err := os.ReadFile("../../postgres/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("CREATE TEMP TABLE events " + string(ddl[len("CREATE TABLE events "):])); err != nil {
		t.Fatal(err)
	}
	sink, err := postgres.New(db, "pg_temp.events")
	if err != nil {
		t.Fatal(err)
	}
	emitter := mtel.New(mtel.Fields{"service": "test"}, sink)
	ctx := mtel.With(t.Context(), "user_id", "U7")
	emitter.Event(ctx, "comment.posted", mtel.Fields{"data": []any{true, nil, 42, "中文"}})
	emitter.Event(ctx, "index.raw", mtel.Fields{"files": []string{"a\x00b"}})
	emitter.Event(ctx, "index.finished", mtel.Fields{"text": "\\u0000"})
	if err := emitter.Flush(t.Context()); err == nil {
		t.Fatal("expected a delivery error for the rejected event")
	}
	if err := emitter.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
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
	defer app.Shutdown(t.Context())

	app.Event(t.Context(), "comment.posted", nil)
	err = app.Flush(t.Context())
	var state interface{ SQLState() string }
	if !errors.As(err, &state) || state.SQLState() != "42P01" {
		t.Fatalf("expected the original undefined table error, got %v", err)
	}
	if !strings.Contains(err.Error(), "table does not exist") || !strings.Contains(err.Error(), "42P01") || strings.Contains(err.Error(), "private_events") {
		t.Fatalf("unexpected missing table diagnostic: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	app.Event(t.Context(), "comment.posted", nil)
	if err := app.Shutdown(t.Context()); err == nil || !strings.Contains(err.Error(), "database is closed") {
		t.Fatalf("expected a closed database error, got %v", err)
	}
}

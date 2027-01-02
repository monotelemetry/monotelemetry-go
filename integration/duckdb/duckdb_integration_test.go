package duckdb_test

import (
	"database/sql"
	"math"
	"os"
	"sync"
	"testing"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"
	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/duckdb"
	"go.monotelemetry.io/mtel/tracecontext"
)

func TestDuckDBBatch(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sink, err := duckdb.New(db, "memory.main.events")
	if err != nil {
		t.Fatal(err)
	}
	ctx := mtel.With(t.Context(), "user_id", "U7")
	defer sink.Shutdown(ctx)
	emitter := mtel.New(mtel.Fields{"service": "comments", "node": mtel.Fields{"id": 3, "primary": true}}, sink)
	emitter.Event(ctx, "comment.posted", nil)
	emitter.Flush(ctx)
	schema, err := os.ReadFile("../../duckdb/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, string(schema)); err != nil {
		t.Fatal(err)
	}

	at := time.Date(2026, 5, 14, 17, 12, 8, 123456789, time.FixedZone("UTC+8", 8*60*60))
	stats := []any{uint64(math.MaxUint64), true, nil, mtel.Fields{"text": "O'Brien 的评论"}}
	for i, mentions := range []int{2, 1} {
		emitter.Capture(ctx, mtel.Record{
			Time: at.Add(time.Duration(i)),
			Name: "comment.posted",
			Body: mtel.Fields{"mentions": mentions, "stats": stats},
		})
	}
	emitter.Flush(ctx)
	var first time.Time
	var stored string
	err = db.QueryRowContext(ctx, `SELECT time, to_json(body.stats)::VARCHAR
FROM events
WHERE name = 'comment.posted' AND context.user_id = 'U7'
ORDER BY time LIMIT 1`).Scan(&first, &stored)
	if err != nil {
		t.Fatal(err)
	}
	if !first.Equal(at) || stored != `[18446744073709551615,true,null,{"text":"O'Brien 的评论"}]` {
		t.Fatal(first, stored)
	}
	emitter.Shutdown(ctx)
	var minute time.Time
	var comments, mentions int
	err = db.QueryRowContext(ctx, `SELECT date_trunc('minute', time) AS minute,
       count(*) AS comments, sum(body.mentions) AS mentions
FROM events
WHERE name = 'comment.posted' AND source.service = 'comments' AND source.node.id = 3 AND source.node.primary = true
GROUP BY minute`).Scan(&minute, &comments, &mentions)
	if err != nil {
		t.Fatal(err)
	}
	if !minute.Equal(at.Truncate(time.Minute)) || comments != 2 || mentions != 3 {
		t.Fatal(minute, comments, mentions)
	}
}

func TestSharedDuckDBSink(t *testing.T) {
	for _, order := range []string{"direct first", "wrapped first"} {
		t.Run(order, func(t *testing.T) {
			ctx := t.Context()
			db, err := sql.Open("duckdb", "")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			sink, err := duckdb.NewWithOptions(ctx, db, "events", batch.Options{AutoCreateTable: true})
			if err != nil {
				t.Fatal(err)
			}
			defer sink.Shutdown(ctx)
			app := mtel.New(nil, sink)
			worker := mtel.New(nil, mtel.MultiSink(
				tracecontext.TraceIDSink(sink),
				mtel.FilterByName(sink, func(string) bool { return false }),
			))
			first, last := app, worker
			if order == "wrapped first" {
				first, last = worker, app
			}

			checkEvents := func(want string) {
				t.Helper()
				var names string
				err := db.QueryRowContext(ctx, "SELECT string_agg(name, ',' ORDER BY name) FROM events").Scan(&names)
				if err != nil || names != want {
					t.Fatalf("events = %q, want %q, err = %v", names, want, err)
				}
			}
			worker.Event(ctx, "file.indexed", nil)
			if err := worker.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			checkEvents("file.indexed")

			first.Event(ctx, "file.saved", nil)
			var group sync.WaitGroup
			for range 4 {
				group.Go(func() { first.Shutdown(ctx) })
			}
			group.Wait()
			checkEvents("file.indexed,file.saved")

			first.Event(ctx, "writer.closed", nil)
			last.Event(ctx, "file.updated", nil)
			if err := last.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			checkEvents("file.indexed,file.saved,file.updated")

			sink.Emit(ctx, mtel.Record{Name: "writer.closed"})
			sink.Flush(ctx)
			checkEvents("file.indexed,file.saved,file.updated")
		})
	}
}

func TestConcurrentTableCreation(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	open := func() {
		sink, err := duckdb.NewWithOptions(ctx, db, "events", batch.Options{AutoCreateTable: true})
		if err != nil {
			t.Error(err)
			return
		}
		sink.Shutdown(ctx)
	}
	var group sync.WaitGroup
	group.Go(open)
	group.Go(open)
	group.Wait()
	if _, err := db.Exec("COMMENT ON TABLE events IS 'ours'"); err != nil {
		t.Fatal(err)
	}
	open()
	var comment string
	err = db.QueryRow("SELECT comment FROM duckdb_tables() WHERE table_name = 'events'").Scan(&comment)
	if err != nil || comment != "ours" {
		t.Fatalf("comment = %q, err = %v", comment, err)
	}
}

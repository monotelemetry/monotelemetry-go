package clickhouse_test

import (
	"crypto/rand"
	"net/netip"
	"os"
	"strings"
	"testing"
	"time"

	driver "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/clickhouse"
)

func TestClickHouseBatch(t *testing.T) {
	addr := os.Getenv("MTEL_CLICKHOUSE_HTTP_ADDR")
	if addr == "" {
		t.Skip("MTEL_CLICKHOUSE_HTTP_ADDR is not set")
	}
	endpoint, err := netip.ParseAddrPort(addr)
	if err != nil || !endpoint.Addr().IsLoopback() {
		t.Fatal("expected a local ClickHouse HTTP address")
	}
	db, err := driver.Open(&driver.Options{Protocol: driver.HTTP, Addr: []string{addr}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := mtel.With(t.Context(), "user_id", "U7")
	var database string
	if err := db.QueryRow(ctx, "SELECT currentDatabase()").Scan(&database); err != nil {
		t.Fatal("failed to connect to ClickHouse")
	}
	table := "events_" + rand.Text()
	sink, err := clickhouse.New(db, database+"."+table)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Shutdown(ctx)
	emitter := mtel.New(mtel.Fields{"service": "comments", "node": mtel.Fields{"id": 3, "primary": true}}, sink.Emit)
	if err := emitter.Event(ctx, "comment.posted", nil); err != nil {
		t.Fatal(err)
	}
	if err := sink.Flush(ctx); err == nil || strings.Contains(err.Error(), table) {
		t.Fatalf("unexpected missing table error: %v", err)
	}
	schema, err := os.ReadFile("../../clickhouse/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(ctx, strings.Replace(string(schema), "CREATE TABLE events", "CREATE TABLE "+table, 1)); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Exec(ctx, "DROP TABLE "+table+" SYNC"); err != nil {
			t.Error(err)
		}
	}()

	at := time.Date(2026, 5, 14, 17, 14, 8, 123456789, time.FixedZone("UTC+8", 8*60*60))
	for i, mentions := range []int{2, 1} {
		if err := emitter.Capture(ctx, mtel.Record{
			Time: at.Add(time.Duration(i)),
			Name: "comment.posted",
			Body: mtel.Fields{"mentions": mentions, "day": "2026-05-14"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	var comments uint64
	var mentions int64
	var day string
	err = db.QueryRow(ctx, `SELECT count(), sum(body.mentions.:Int64), any(body.day.:String)
FROM `+table+`
WHERE name = 'comment.posted' AND context['user_id'] = 'U7' AND source.service.:String = 'comments' AND source.node.id.:Int64 = 3 AND source.node.primary.:Bool`).Scan(&comments, &mentions, &day)
	if err != nil {
		t.Fatal(err)
	}
	if comments != 2 || mentions != 3 || day != "2026-05-14" {
		t.Fatal(comments, mentions, day)
	}
	if err := emitter.Capture(ctx, mtel.Record{
		Time:    at,
		Name:    "notification.sent",
		Source:  mtel.Fields{"service": "notifications", "version": "2.4.1"},
		Context: map[string]string{"comment_id": "C9"},
		Body: mtel.Fields{
			"recipient_id": "U2",
			"stats": mtel.Fields{
				"empty":    mtel.Fields{},
				"objects":  []mtel.Fields{{"a": 1}, {"b": 2}},
				"flags":    []any{true, nil, 0.125, int64(42)},
				"missing":  nil,
				"trace.id": "literal",
				"trace":    mtel.Fields{"id": "nested", "missing": nil},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := sink.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	var timestamp time.Time
	var recipient, version, stats string
	err = db.QueryRow(ctx, `SELECT time, body.recipient_id.:String, source.version.:String, toJSONString(body.^stats)
FROM `+table+`
WHERE name = 'notification.sent' AND context['comment_id'] = 'C9'
SETTINGS json_type_escape_dots_in_keys = 1, output_format_json_quote_64bit_integers = 0`).Scan(&timestamp, &recipient, &version, &stats)
	if err != nil {
		t.Fatal(err)
	}
	const wantStats = `{"flags":[true,null,0.125,42],"objects":[{"a":1},{"b":2}],"trace.id":"literal","trace":{"id":"nested"}}`
	if !timestamp.Equal(at) || recipient != "U2" || version != "2.4.1" || stats != wantStats {
		t.Fatal(timestamp, recipient, version, stats)
	}
}

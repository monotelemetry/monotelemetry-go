package snowflake_test

import (
	"database/sql"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snowflakedb/gosnowflake/v2"
	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/internal/testutil"
	"go.monotelemetry.io/mtel/snowflake"
)

func TestSnowflakeBatch(t *testing.T) {
	if msg, parent := testutil.RunIsolated(t); parent {
		if !strings.Contains(msg, "Snowflake") || strings.Contains(msg, "private detail") {
			t.Fatalf("unexpected diagnostics %q", msg)
		}
		return
	}
	t.Setenv("SNOWFLAKE_DISABLE_PLATFORM_DETECTION", "true")
	t.Setenv("SF_DISABLE_MINICORE", "true")
	logger := gosnowflake.GetLogger()
	defer logger.SetLogLevel(logger.GetLogLevel())
	if err := logger.SetLogLevel("fatal"); err != nil {
		t.Fatal(err)
	}
	events := []mtel.Record{{
		Time:    time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC),
		Name:    "comment.'posted?",
		Source:  mtel.Fields{"service": "comments", "service_version": "v2"},
		Context: map[string]string{"user_id": "U7"},
		Body: mtel.Fields{
			"mentions": 3,
			"nested":   []any{true, nil, 0.125, mtel.Fields{"id": int64(9007199254740993), "text": "评论"}},
		},
	}, {
		Time: time.Unix(0, 0).UTC(), Name: "comment.sent",
		Source: mtel.Fields{}, Context: map[string]string{}, Body: mtel.Fields{},
	}}
	want, err := json.Marshal(events)
	if err != nil {
		t.Fatal(err)
	}
	var creates, inserts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/session/v1/login-request":
			io.WriteString(w, `{"success":true,"data":{"token":"local","masterToken":"mock","sessionId":1}}`)
		case "/session":
			io.WriteString(w, `{"success":true}`)
		case "/queries/v1/query-request":
			var q struct {
				SQLText  string
				Bindings map[string]struct{ Type, Value string }
			}
			if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if q.SQLText == "SELECT 1" {
				io.WriteString(w, `{"success":true}`)
				return
			}
			if strings.HasPrefix(q.SQLText, "CREATE TABLE IF NOT EXISTS IDENTIFIER(?)") {
				creates.Add(1)
				if len(q.Bindings) != 1 || q.Bindings["1"].Value != `"ANALYTICS"."_APP2"."EVENTS"` || !strings.Contains(q.SQLText, "One row per MonoTelemetry event") {
					t.Errorf("unexpected create: %v", q)
				}
				io.WriteString(w, `{"success":true,"data":{"rowtype":[],"rowset":[]}}`)
				return
			}
			if !strings.HasPrefix(q.SQLText, "INSERT INTO IDENTIFIER(?) (time, name, body, source, context)") ||
				!strings.Contains(q.SQLText, "TO_TIMESTAMP_NTZ(") ||
				!strings.Contains(q.SQLText, "value:name::string, value:body, value:source, value:context") ||
				!strings.Contains(q.SQLText, "FLATTEN(INPUT => PARSE_JSON(?))") || strings.Contains(q.SQLText, "posted") {
				t.Errorf("unexpected SQL: %s", q.SQLText)
			}
			table, data := q.Bindings["1"], q.Bindings["2"]
			if len(q.Bindings) != 2 || table.Type != "TEXT" || table.Value != `"ANALYTICS"."_APP2"."EVENTS"` || data.Type != "TEXT" {
				t.Errorf("unexpected bindings: %v", q.Bindings)
			}
			switch inserts.Add(1) {
			case 1:
				if data.Value != string(want) {
					t.Errorf("got batch %s, want %s", data.Value, want)
				}
				io.WriteString(w, `{"success":true,"data":{"statementTypeId":12544,"rowtype":[{"name":"number of rows inserted","type":"fixed"}],"rowset":[["2"]]}}`)
				return
			case 2:
				io.WriteString(w, `{"success":true,"data":{"statementTypeId":12544,"rowtype":[{"name":"number of rows inserted","type":"fixed"}],"rowset":[["0"]]}}`)
				return
			}
			io.WriteString(w, `{"success":false,"code":"002003","message":"private detail","data":{"sqlState":"42S02"}}`)
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	addr := server.Listener.Addr().(*net.TCPAddr)
	db := sql.OpenDB(gosnowflake.NewConnector(gosnowflake.SnowflakeDriver{}, gosnowflake.Config{
		Account: "local", User: "mock", Password: "mock",
		Protocol: "http", Host: addr.IP.String(), Port: addr.Port,
	}))
	defer db.Close()
	ctx := t.Context()
	sink, err := snowflake.NewWithOptions(ctx, db, "Analytics._App2.events", batch.Options{AutoCreateTable: true})
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Shutdown(ctx)
	for _, event := range events {
		event.Time = event.Time.In(time.FixedZone("UTC+8", 8*60*60))
		sink.Emit(ctx, event)
	}
	sink.Flush(ctx)
	sink.Emit(ctx, events[0])
	sink.Flush(ctx)
	sink.Emit(ctx, events[1])
	sink.Shutdown(ctx)
	if creates.Load() != 1 {
		t.Fatalf("got %d create requests", creates.Load())
	}
	if inserts.Load() != 3 {
		t.Fatalf("got %d inserts", inserts.Load())
	}
	if err := db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
}

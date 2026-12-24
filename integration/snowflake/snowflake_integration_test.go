package snowflake_test

import (
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/snowflake"
	"github.com/snowflakedb/gosnowflake/v2"
)

func TestSnowflakeBatch(t *testing.T) {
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
		Source:  map[string]string{"service": "comments", "version": "v2"},
		Context: map[string]string{"user_id": "U7"},
		Body: mtel.Fields{
			"mentions": 3,
			"nested":   []any{true, nil, 0.125, mtel.Fields{"id": int64(9007199254740993), "text": "评论"}},
		},
	}, {
		Time: time.Unix(0, 0).UTC(), Name: "comment.sent",
		Source: map[string]string{}, Context: map[string]string{}, Body: mtel.Fields{},
	}}
	want, err := json.Marshal(events)
	if err != nil {
		t.Fatal(err)
	}
	var inserts atomic.Int32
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
			if !strings.HasPrefix(q.SQLText, "INSERT INTO IDENTIFIER(?) (time, name, source, context, body)") ||
				!strings.Contains(q.SQLText, "TO_TIMESTAMP_NTZ(") ||
				!strings.Contains(q.SQLText, "value:name::string, value:source, value:context, value:body") ||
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
	sink, err := snowflake.New(db, "Analytics._App2.events")
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Shutdown(ctx)
	for _, event := range events {
		event.Time = event.Time.In(time.FixedZone("UTC+8", 8*60*60))
		if err := sink.Emit(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := sink.Emit(ctx, events[0]); err != nil {
		t.Fatal(err)
	}
	if err := sink.Flush(ctx); err == nil {
		t.Fatal("accepted a mismatched insert count")
	}
	if err := sink.Emit(ctx, events[1]); err != nil {
		t.Fatal(err)
	}
	var failure *gosnowflake.SnowflakeError
	if err := sink.Shutdown(ctx); !errors.As(err, &failure) || failure.Number != 2003 || strings.Contains(err.Error(), "private detail") {
		t.Fatalf("unexpected insert error: %v", err)
	}
	if inserts.Load() != 3 {
		t.Fatalf("got %d inserts", inserts.Load())
	}
	if err := db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
}

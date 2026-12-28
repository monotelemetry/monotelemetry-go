package bigquery_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/bigquery"
	"go.monotelemetry.io/mtel/internal/testutil"
)

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestBigQuery(t *testing.T) {
	if msg, parent := testutil.RunIsolated(t); parent {
		if !strings.Contains(msg, "BigQuery") || !strings.Contains(msg, "rejected") {
			t.Fatalf("unexpected diagnostics %q", msg)
		}
		return
	}
	var calls int
	client := &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		calls++
		defer r.Body.Close()
		if r.Method != "POST" || r.URL.String() != "https://bigquery.googleapis.com/bigquery/v2/projects/demo-project/datasets/app/tables/events/insertAll" {
			t.Errorf("wrong target: %v", r.URL)
		}
		var payload struct {
			Rows []struct{ JSON map[string]string }
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return nil, err
		}
		row := payload.Rows[0].JSON
		if row["context"] != `{"user_id":"U7"}` || row["body"] != `{"data":["中文",true,42]}` {
			t.Errorf("unexpected JSON fields: %v", row)
		}
		body := "{}"
		if calls > 1 {
			body = `{"insertErrors":[{"index":0}]}`
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	if _, err := bigquery.New(client, "events"); err == nil {
		t.Fatal("accepted invalid table")
	}
	sink, err := bigquery.New(client, "demo-project.app.events")
	if err != nil {
		t.Fatal(err)
	}
	app := mtel.New(nil, sink)
	for range 2 {
		app.Event(mtel.With(t.Context(), "user_id", "U7"), "comment.posted", mtel.Fields{"data": []any{"中文", true, 42}})
		sink.Flush(t.Context())
	}
	sink.Shutdown(t.Context())
	if calls != 2 {
		t.Fatalf("got %d requests", calls)
	}
}

func TestEmulator(t *testing.T) {
	base := os.Getenv("MTEL_BIGQUERY_EMULATOR")
	if base == "" {
		t.Skip("MTEL_BIGQUERY_EMULATOR is unset")
	}
	server, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: transport(func(req *http.Request) (*http.Response, error) {
		copy := req.Clone(req.Context())
		copy.URL.Scheme, copy.URL.Host = server.Scheme, server.Host
		copy.Host = server.Host
		return http.DefaultTransport.RoundTrip(copy)
	})}
	sink, err := bigquery.New(client, "mtel-local.telemetry.events")
	if err != nil {
		t.Fatal(err)
	}
	app := mtel.New(mtel.Fields{"service": "go"}, sink)
	key := fmt.Sprint(time.Now().UnixNano())
	app.Event(mtel.With(t.Context(), "request_id", key), "comment.posted", mtel.Fields{"data": []any{"中文", true, 42}})
	sink.Shutdown(t.Context())
	sql := fmt.Sprintf(`SELECT COUNT(*) FROM telemetry.events
		WHERE time IS NOT NULL AND name = 'comment.posted'
		AND JSON_VALUE(source, '$.service') = 'go'
		AND JSON_VALUE(context, '$.request_id') = '%s'
		AND JSON_VALUE(body, '$.data[0]') = '中文'`, key)
	payload, err := json.Marshal(map[string]any{"query": sql, "useLegacySql": false})
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.Post(base+"/bigquery/v2/projects/mtel-local/queries", "application/json", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var result struct {
		Rows []struct{ F []struct{ V string } }
	}
	if err := json.NewDecoder(res.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 1 || len(result.Rows[0].F) != 1 || result.Rows[0].F[0].V != "1" {
		t.Fatalf("unexpected round trip: %+v", result)
	}
}

func TestBigQuerySkipsOversizedRows(t *testing.T) {
	var names []string
	client := &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		var payload struct {
			Rows []struct{ JSON struct{ Name string } }
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return nil, err
		}
		if len(payload.Rows) == 0 {
			t.Error("empty request")
		}
		for _, row := range payload.Rows {
			names = append(names, row.JSON.Name)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})}
	sink, err := bigquery.New(client, "demo-project.app.events")
	if err != nil {
		t.Fatal(err)
	}
	app := mtel.New(nil, sink)
	app.Event(t.Context(), "before", nil)
	app.Event(t.Context(), "oversized", mtel.Fields{"payload": strings.Repeat(`"`, 2_500_000)})
	app.Event(t.Context(), "after", nil)
	app.Shutdown(t.Context())
	if strings.Join(names, ",") != "before,after" {
		t.Fatal(names)
	}
}

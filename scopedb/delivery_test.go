package scopedb_test

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	driver "github.com/scopedb/goscopedb"
	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/batch"
	"go.monotelemetry.io/mtel/scopedb"
)

func TestLargeEventUsesItsOwnBatchWithinBufferLimit(t *testing.T) {
	sizes := make(chan int, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reader, err := gzip.NewReader(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		defer reader.Close()
		data, err := io.ReadAll(reader)
		if err != nil {
			t.Error(err)
			return
		}
		if bytes.Count(data, []byte{'\n'}) != 1 {
			t.Error("expected one row per batch")
		}
		sizes <- len(data)
		fmt.Fprint(w, `{"num_rows_inserted":1}`)
	}))
	defer server.Close()
	client, err := driver.NewClient(driver.Config{Endpoint: server.URL, Compression: driver.CompressionGzip})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	sink, err := scopedb.NewWithOptions(t.Context(), client.Table("events"), batch.Options{MaxBufferedBytes: 6 << 20})
	if err != nil {
		t.Fatal(err)
	}
	app := mtel.New(nil, sink)
	app.Event(t.Context(), "before", nil)
	app.Event(t.Context(), "large", mtel.Fields{"payload": strings.Repeat("x", 5<<20)})
	app.Event(t.Context(), "oversized", mtel.Fields{"payload": strings.Repeat("x", 6<<20)})
	app.Event(t.Context(), "after", nil)
	app.Shutdown(t.Context())
	close(sizes)
	var batches []int
	for size := range sizes {
		batches = append(batches, size)
	}
	if len(batches) != 3 || batches[1] < 5<<20 || batches[1] > 6<<20 {
		t.Fatalf("unexpected batch sizes: %v", batches)
	}
}

func TestCreateOnlyIfMissing(t *testing.T) {
	var calls []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Method+" "+r.URL.RequestURI())
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "GET" {
			if len(calls) == 1 {
				w.WriteHeader(404)
				fmt.Fprint(w, `{"error":{"code":"not_found","message":"missing"}}`)
				return
			}
			w.Header().Set("ETag", `"13"`)
			fmt.Fprint(w, `{"name":"custom","comment":"ours","future":{"encoding":"v2"}}`)
			return
		}
		var table driver.CatalogTable
		if err := json.NewDecoder(r.Body).Decode(&table); err != nil {
			t.Error(err)
			return
		}
		if table.Name != "custom" || table.Comment == nil || *table.Comment != "One row per MonoTelemetry event" || len(table.Columns) != 5 || len(table.Columns[2].Indexes) != 1 {
			t.Error("unexpected table definition")
		}
		if r.URL.Query().Get("dry_run") == "true" {
			w.Header().Set("ETag", `"12"`)
			fmt.Fprint(w, `{"before":null,"after":{"name":"custom"},"destructive":false}`)
			return
		}
		if r.Header.Get("If-Match") != `"12"` {
			t.Error("missing catalog precondition")
		}
		w.WriteHeader(412)
		fmt.Fprint(w, `{"error":{"code":"precondition_failed","message":"catalog changed"}}`)
	}))
	defer server.Close()
	client, err := driver.NewClient(driver.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	table := client.Table("custom")
	table.Database, table.Schema = "db", "logs"
	opts := batch.Options{AutoCreateTable: true}
	sink, err := scopedb.NewWithOptions(t.Context(), table, opts)
	if err != nil {
		t.Fatal(err)
	}
	sink.Shutdown(t.Context())
	server.Close()
	const path = "/v1/catalog/databases/db/schemas/logs/tables/custom"
	if !slices.Equal(calls, []string{"GET " + path, "PUT " + path + "?dry_run=true", "PUT " + path, "GET " + path}) {
		t.Fatalf("unexpected catalog requests %v", calls)
	}
}

func TestUnknownCreationOutcomeStopsSetup(t *testing.T) {
	var calls []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET":
			calls = append(calls, "get")
			w.WriteHeader(404)
			fmt.Fprint(w, `{"error":{"code":"not_found","message":"missing"}}`)
		case r.URL.Query().Get("dry_run") == "true":
			calls = append(calls, "preview")
			w.Header().Set("ETag", `"12"`)
			fmt.Fprint(w, `{"before":null,"after":{"name":"events","future":true},"destructive":false}`)
		default:
			calls = append(calls, "apply")
			w.WriteHeader(412)
			fmt.Fprint(w, `{"error":{"code":"precondition_failed"}}`)
		}
	}))
	defer server.Close()
	client, err := driver.NewClient(driver.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	_, err = scopedb.NewWithOptions(t.Context(), client.Table("events"), batch.Options{AutoCreateTable: true})
	server.Close()
	if failure, ok := errors.AsType[*driver.Error](err); !ok || failure.CatalogOutcome != driver.CatalogMutationUnknown {
		t.Fatalf("unexpected result: %v", err)
	}
	if !slices.Equal(calls, []string{"get", "preview", "apply"}) {
		t.Fatalf("replayed uncertain write: %v", calls)
	}
}

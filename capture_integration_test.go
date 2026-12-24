package mtel_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/mtelslog"
	"github.com/monotelemetry/monotelemetry-go/mteltrace"
	"github.com/monotelemetry/monotelemetry-go/mtelzap"
	"github.com/monotelemetry/monotelemetry-go/otlp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	collector "go.opentelemetry.io/proto/slim/otlp/collector/logs/v1"
	logs "go.opentelemetry.io/proto/slim/otlp/logs/v1"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestNativeInstrumentationToCollector(t *testing.T) {
	records := make(chan *logs.LogRecord, 16)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		var req collector.ExportLogsServiceRequest
		if err := proto.Unmarshal(data, &req); err != nil {
			t.Error(err)
			return
		}
		for _, resource := range req.ResourceLogs {
			records <- resource.ScopeLogs[0].LogRecords[0]
		}
		w.WriteHeader(200)
	}))
	defer receiver.Close()
	batch, err := otlp.BatchHTTP(receiver.URL)
	if err != nil {
		t.Fatal(err)
	}
	var logger *slog.Logger
	var transport trace.Tracer
	emitter := mtel.New(map[string]string{"service": "catalog"}, func(ctx context.Context, r mtel.Record) error {
		if r.Body["message"] != "sink diagnostic" {
			logger.InfoContext(ctx, "sink diagnostic")
		}
		if transport != nil && r.Body["span_name"] != "export" {
			_, sending := transport.Start(ctx, "export")
			sending.End()
		}
		return batch.Emit(ctx, r)
	})
	handler := mtelslog.New(emitter)
	logger = slog.New(handler)
	traceID := trace.TraceID{1}
	spanID := trace.SpanID{2}
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: 1}))
	ctx = mtel.With(ctx, "product_id", "P42")
	if err := emitter.Event(ctx, "product.found", nil); err != nil {
		t.Fatal(err)
	}
	logger.With("cache", "local").WithGroup("payload").WarnContext(ctx, "lookup", slog.Int("count", 2), "err", errors.New("missing"))
	slog.NewLogLogger(handler, slog.LevelError).Print("legacy")
	zap.New(mtelzap.New(ctx, emitter), zap.AddCaller()).Named("store").With(zap.String("event.name", "stock.adjusted")).Info("stored", zap.Int("quantity", 3))
	at := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(mteltrace.NewProcessor(emitter)))
	transport = provider.Tracer("transport")
	child, span := provider.Tracer("catalog").Start(ctx, "reserve",
		trace.WithTimestamp(at),
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("code.file.path", "warehouse.go"), attribute.Int("code.line.number", 42)),
		trace.WithLinks(trace.Link{SpanContext: trace.SpanContextFromContext(ctx), Attributes: []attribute.KeyValue{attribute.String("role", "origin")}}),
	)
	sc := span.SpanContext()
	trace.SpanFromContext(child).AddEvent("stock.reserved", trace.WithTimestamp(at.Add(time.Second)), trace.WithAttributes(attribute.Int("quantity", 4)))
	span.SetAttributes(attribute.Int("count", 4))
	span.SetStatus(codes.Error, "shortage")
	span.End(trace.WithTimestamp(at.Add(2 * time.Second)))
	span.AddEvent("ignored")
	_, other := provider.Tracer("library").Start(t.Context(), "background")
	other.End()
	if err := provider.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := batch.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(records) != 9 {
		t.Fatalf("got %d records", len(records))
	}
	for i, name := range []string{"product.found", "log.record", "log.record", "stock.adjusted"} {
		entry := <-records
		attrs := values(entry.Attributes)
		body := values(attrs["mtel.body"].GetKvlistValue().GetValues())
		inherited := values(attrs["mtel.context"].GetKvlistValue().GetValues())
		if entry.EventName != name || entry.TimeUnixNano == 0 || attrs["code.file.path"].GetStringValue() != "capture_integration_test.go" {
			t.Fatal(i, entry)
		}
		if i != 2 && (inherited["product_id"].GetStringValue() != "P42" || !bytes.Equal(entry.TraceId, traceID[:]) || !bytes.Equal(entry.SpanId, spanID[:]) || entry.Flags != 1) {
			t.Fatal(i, entry)
		}
		if (i == 1 || i == 3) && (inherited["trace_id"].GetStringValue() != traceID.String() || inherited["span_id"].GetStringValue() != spanID.String()) {
			t.Fatal(entry)
		}
		switch i {
		case 1:
			payload := values(body["payload"].GetKvlistValue().GetValues())
			if body["message"].GetStringValue() != "lookup" || body["level"].GetStringValue() != "warn" || body["cache"].GetStringValue() != "local" || payload["count"].GetIntValue() != 2 || payload["err"].GetStringValue() != "missing" {
				t.Fatal(entry)
			}
		case 2:
			if body["message"].GetStringValue() != "legacy" || body["level"].GetStringValue() != "error" || len(inherited) > 0 || len(entry.TraceId) > 0 {
				t.Fatal(entry)
			}
		case 3:
			if body["message"].GetStringValue() != "stored" || body["level"].GetStringValue() != "info" || body["quantity"].GetIntValue() != 3 || body["logger"].GetStringValue() != "store" {
				t.Fatal(entry)
			}
		}
	}
	for i, name := range []string{"span.started", "stock.reserved", "span.ended", "span.started", "span.ended"} {
		entry := <-records
		attrs := values(entry.Attributes)
		body := values(attrs["mtel.body"].GetKvlistValue().GetValues())
		inherited := values(attrs["mtel.context"].GetKvlistValue().GetValues())
		id := sc
		if i >= 3 {
			id = other.SpanContext()
		}
		nativeTrace, nativeSpan := id.TraceID(), id.SpanID()
		if entry.EventName != name || body["duration_ms"] != nil || inherited["trace_id"].GetStringValue() != id.TraceID().String() || inherited["span_id"].GetStringValue() != id.SpanID().String() || !bytes.Equal(entry.TraceId, nativeTrace[:]) || !bytes.Equal(entry.SpanId, nativeSpan[:]) || entry.Flags != 1 {
			t.Fatal(i, entry)
		}
		if i < 3 && (entry.TimeUnixNano != uint64(at.Add(time.Duration(i)*time.Second).UnixNano()) || inherited["product_id"].GetStringValue() != "P42") {
			t.Fatal(i, entry)
		}
		switch i {
		case 0, 2:
			if attrs["code.file.path"].GetStringValue() != "warehouse.go" || attrs["code.line.number"].GetIntValue() != 42 {
				t.Fatal(entry)
			}
			if body["span_name"].GetStringValue() != "reserve" || body["kind"].GetStringValue() != "client" || body["parent_span_id"].GetStringValue() != spanID.String() {
				t.Fatal(entry)
			}
			if i == 2 {
				a := values(body["attributes"].GetKvlistValue().GetValues())
				if body["status"].GetStringValue() != "error" || body["status_message"].GetStringValue() != "shortage" || a["count"].GetIntValue() != 4 {
					t.Fatal(entry)
				}
				links := body["links"].GetArrayValue().GetValues()
				if len(links) != 1 {
					t.Fatal(entry)
				}
				link := values(links[0].GetKvlistValue().GetValues())
				linkAttrs := values(link["attributes"].GetKvlistValue().GetValues())
				if link["trace_id"].GetStringValue() != traceID.String() || link["span_id"].GetStringValue() != spanID.String() || linkAttrs["role"].GetStringValue() != "origin" {
					t.Fatal(entry)
				}
			}
		case 1:
			if body["quantity"].GetIntValue() != 4 {
				t.Fatal(entry)
			}
		case 4:
			if body["status"].GetStringValue() != "unset" || body["parent_span_id"] != nil {
				t.Fatal(entry)
			}
		}
	}
}

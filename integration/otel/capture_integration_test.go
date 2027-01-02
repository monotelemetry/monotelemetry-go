package mtel_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/mtelslog"
	"go.monotelemetry.io/mtel/mtelzap"
	"go.monotelemetry.io/mtel/opentelemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	collector "go.opentelemetry.io/proto/slim/otlp/collector/logs/v1"
	logs "go.opentelemetry.io/proto/slim/otlp/logs/v1"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/protobuf/proto"
)

func httpExporter(t *testing.T, endpoint string, opts ...otlploghttp.Option) *otlploghttp.Exporter {
	t.Helper()
	exporter, err := otlploghttp.New(t.Context(), append(opts, otlploghttp.WithEndpointURL(endpoint+"/v1/logs"))...)
	if err != nil {
		t.Fatal(err)
	}
	return exporter
}

func httpSink(t *testing.T, endpoint string, opts ...otlploghttp.Option) mtel.Sink {
	t.Helper()
	processor := sdklog.NewSimpleProcessor(httpExporter(t, endpoint, opts...))
	t.Cleanup(func() { _ = processor.Shutdown(context.Background()) })
	return opentelemetry.NewSinkFromProcessor(processor)
}

func logReceiver(t *testing.T) (string, <-chan *logs.ResourceLogs) {
	records := make(chan *logs.ResourceLogs, 16)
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
		for _, res := range req.ResourceLogs {
			for _, scope := range res.ScopeLogs {
				for _, entry := range scope.LogRecords {
					records <- &logs.ResourceLogs{
						Resource: res.Resource, SchemaUrl: res.SchemaUrl,
						ScopeLogs: []*logs.ScopeLogs{{Scope: scope.Scope, SchemaUrl: scope.SchemaUrl, LogRecords: []*logs.LogRecord{entry}}},
					}
				}
			}
		}
		w.WriteHeader(200)
	}))
	t.Cleanup(receiver.Close)
	return receiver.URL, records
}

func checkCapturedLog(t *testing.T, entry *logs.LogRecord, severity logs.SeverityNumber, level, message string) {
	t.Helper()
	if entry.SeverityNumber != severity || entry.SeverityText != level || entry.Body.GetStringValue() != message {
		t.Fatal(level, entry)
	}
	attrs := values(entry.Attributes)
	body := groupFields(attrs, "body")
	if body["msg"] != nil || body["level"] != nil || attrs["msg"] != nil || attrs["level"] != nil {
		t.Fatal(level, entry)
	}
}

func TestWrappedLoggersFollowApplicationLevels(t *testing.T) {
	var output bytes.Buffer
	var messages []string
	app := mtel.New(nil, mtel.SinkFunc(func(ctx context.Context, r mtel.Record) {
		messages = append(messages, r.Body["msg"].(string))
	}))
	var level slog.LevelVar
	s := slog.New(mtelslog.Wrap(slog.NewTextHandler(&output, &slog.HandlerOptions{Level: &level}), app)).With("app", "comments")
	s.Debug("hidden slog")
	s.Info("published")
	level.Set(slog.LevelDebug)
	s.Debug("saved")
	zapLevel := zap.NewAtomicLevelAt(zap.WarnLevel)
	core := zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(&output), zapLevel)
	z := zap.New(core, mtelzap.Wrap(app)).With(zap.String("app", "comments"))
	z.Info("hidden zap")
	z.Warn("delayed")
	zapLevel.SetLevel(zap.InfoLevel)
	z.Info("sent")
	if strings.Join(messages, ",") != "published,saved,delayed,sent" || strings.Contains(output.String(), "hidden") {
		t.Fatal(messages, output.String())
	}
	for _, msg := range messages {
		if strings.Count(output.String(), msg) != 1 {
			t.Fatal(msg, output.String())
		}
	}
}

func TestNativeInstrumentationToCollector(t *testing.T) {
	endpoint, records := logReceiver(t)
	processor := sdklog.NewBatchProcessor(httpExporter(t, endpoint))
	batch := opentelemetry.NewSinkFromProcessor(processor)
	var logger *slog.Logger
	var transport trace.Tracer
	emitter := mtel.New(mtel.Fields{"service": "catalog"}, mtel.SinkFunc(func(ctx context.Context, r mtel.Record) {
		if r.Body["msg"] != "sink diagnostic" {
			logger.InfoContext(ctx, "sink diagnostic")
		}
		if transport != nil && r.Body["span_name"] != "export" {
			_, sending := transport.Start(ctx, "export")
			sending.End()
		}
		batch.Emit(ctx, r)
	}))
	handler := mtelslog.New(emitter)
	logger = slog.New(handler)
	traceID := trace.TraceID{1}
	spanID := trace.SpanID{2}
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: 1}))
	ctx = mtel.With(ctx, "product_id", "P42")
	emitter.Event(ctx, "item.created", mtel.Fields{"message": "item"})
	logger.With("cache", "local").WithGroup("payload").WarnContext(ctx, "lookup", slog.Int("count", 2), "err", errors.New("missing"))
	slog.NewLogLogger(handler, slog.LevelError).Print("legacy")
	zap.New(mtelzap.New(emitter), zap.AddCaller()).Named("store").With(mtelzap.Context(ctx), zap.String("event.name", "stock.adjusted")).Info("stored", zap.Int("quantity", 3))
	at := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(opentelemetry.NewSpanProcessor(emitter)))
	transport = provider.Tracer("transport")
	local := mtel.With(mtel.With(ctx, "trace_id", "local-trace"), "span_id", "local-span")
	child, span := provider.Tracer("catalog").Start(local, "initial",
		trace.WithTimestamp(at),
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("code.file.path", "warehouse.go"), attribute.Int("code.line.number", 42)),
		trace.WithLinks(trace.Link{SpanContext: trace.SpanContextFromContext(ctx), Attributes: []attribute.KeyValue{attribute.String("role", "origin")}}),
	)
	sc := span.SpanContext()
	trace.SpanFromContext(child).AddEvent("log", trace.WithTimestamp(at.Add(time.Second)),
		trace.WithAttributes(attribute.Int("quantity", 4), attribute.String("level", "info"), attribute.String("msg", "reserved"), attribute.String("message", "item")))
	span.SetName("reserve")
	span.SetAttributes(attribute.Int("count", 4), attribute.Int("body.duration_s", 42))
	span.SetStatus(codes.Error, "shortage")
	span.End(trace.WithTimestamp(at.Add(2 * time.Second)))
	span.AddEvent("ignored")
	_, other := provider.Tracer("library").Start(t.Context(), "log", trace.WithAttributes(attribute.String("level", "WARN"), attribute.String("msg", "background")))
	other.End()
	if err := provider.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := processor.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(records) != 7 {
		t.Fatalf("got %d records", len(records))
	}
	byScope := make(map[string][]*logs.LogRecord)
	for range 7 {
		scope := (<-records).ScopeLogs[0]
		byScope[scope.Scope.Name] = append(byScope[scope.Scope.Name], scope.LogRecords...)
	}
	if len(byScope["monotelemetry"]) != 4 || len(byScope["store"]) != 1 || len(byScope["catalog"]) != 1 || len(byScope["library"]) != 1 {
		t.Fatal(byScope)
	}
	ordinary := byScope["monotelemetry"]
	spans := []*logs.LogRecord{byScope["catalog"][0], ordinary[3], byScope["library"][0]}
	plain := append(ordinary[:3:3], byScope["store"][0])
	for i, name := range []string{"item.created", "log", "log", "stock.adjusted"} {
		entry := plain[i]
		attrs := values(entry.Attributes)
		body := groupFields(attrs, "body")
		inherited := groupFields(attrs, "context")
		if entry.EventName != name || entry.TimeUnixNano == 0 || attrs["code.file.path"].GetStringValue() != "capture_integration_test.go" {
			t.Fatal(i, entry)
		}
		if i != 2 && (inherited["product_id"].GetStringValue() != "P42" || !bytes.Equal(entry.TraceId, traceID[:]) || !bytes.Equal(entry.SpanId, spanID[:]) || entry.Flags != 1) {
			t.Fatal(i, entry)
		}
		if inherited["trace_id"] != nil || inherited["span_id"] != nil {
			t.Fatal(entry)
		}
		switch i {
		case 0:
			if entry.SeverityNumber != 0 || entry.SeverityText != "" || entry.Body.GetStringValue() != name || body["message"].GetStringValue() != "item" {
				t.Fatal(entry)
			}
		case 1:
			payload := values(body["payload"].GetKvlistValue().GetValues())
			checkCapturedLog(t, entry, 13, "WARN", "lookup")
			if body["cache"].GetStringValue() != "local" || payload["count"].GetIntValue() != 2 || payload["err"].GetStringValue() != "missing" || attrs["exception.message"] != nil || attrs["source.error_path"] != nil {
				t.Fatal(entry)
			}
		case 2:
			checkCapturedLog(t, entry, 17, "ERROR", "legacy")
			if len(inherited) > 0 || len(entry.TraceId) > 0 {
				t.Fatal(entry)
			}
		case 3:
			checkCapturedLog(t, entry, 9, "INFO", "stored")
			if body["quantity"].GetIntValue() != 3 || body["logger"] != nil || body["event.name"] != nil {
				t.Fatal(entry)
			}
		}
	}
	for i, name := range []string{"span", "log", "span"} {
		entry := spans[i]
		attrs := values(entry.Attributes)
		body := groupFields(attrs, "body")
		inherited := groupFields(attrs, "context")
		id := sc
		if i >= 2 {
			id = other.SpanContext()
		}
		nativeTrace, nativeSpan := id.TraceID(), id.SpanID()
		contextTrace, contextSpan := "", ""
		if i < 2 {
			contextTrace, contextSpan = "local-trace", "local-span"
		}
		if inherited["trace_id"].GetStringValue() != contextTrace || inherited["span_id"].GetStringValue() != contextSpan {
			t.Fatal(i, entry)
		}
		if i == 1 {
			checkCapturedLog(t, entry, 9, "info", "reserved")
		} else if entry.SeverityNumber != 0 || entry.SeverityText != "" || entry.Body.GetStringValue() != name {
			t.Fatal(i, entry)
		}
		if entry.EventName != name {
			t.Fatal(i, entry)
		}
		if i < 2 {
			if len(entry.TraceId) != 0 || len(entry.SpanId) != 0 || entry.Flags != 0 {
				t.Fatal(i, entry)
			}
		} else if !bytes.Equal(entry.TraceId, nativeTrace[:]) || !bytes.Equal(entry.SpanId, nativeSpan[:]) || entry.Flags != 1 {
			t.Fatal(i, entry)
		}
		if _, timed := body["duration_s"]; timed != (name == "span") {
			t.Fatal(i, entry)
		}
		if i < 2 {
			want := at.Add(time.Second)
			if name == "span" {
				want = at.Add(2 * time.Second)
			}
			if entry.TimeUnixNano != uint64(want.UnixNano()) || inherited["product_id"].GetStringValue() != "P42" {
				t.Fatal(i, entry)
			}
		}
		switch i {
		case 0:
			if attrs["code.file.path"].GetStringValue() != "warehouse.go" || attrs["code.line.number"].GetIntValue() != 42 {
				t.Fatal(entry)
			}
			if body["span_name"].GetStringValue() != "reserve" || body["kind"].GetStringValue() != "client" || body["parent_span_id"].GetStringValue() != spanID.String() {
				t.Fatal(entry)
			}
			original := values(body["attributes"].GetKvlistValue().GetValues())
			if body["duration_s"].GetDoubleValue() != 2 || original["body.duration_s"].GetIntValue() != 42 {
				t.Fatal(entry)
			}
			if body["trace_flags"].GetIntValue() != 1 || body["status"].GetStringValue() != "error" || body["status_message"].GetStringValue() != "shortage" || attrs["count"].GetIntValue() != 4 {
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
		case 1:
			if body["quantity"].GetIntValue() != 4 || body["message"].GetStringValue() != "item" || attrs["source.component"].GetStringValue() != "catalog" {
				t.Fatal(entry)
			}
		case 2:
			if body["status"].GetStringValue() != "unset" || body["parent_span_id"] != nil {
				t.Fatal(entry)
			}
		}
	}
}

func TestCapturedLogLevelsToCollector(t *testing.T) {
	endpoint, records := logReceiver(t)
	send := httpSink(t, endpoint)
	emitter := mtel.New(nil, mtel.SinkFunc(func(ctx context.Context, r mtel.Record) {
		if r.Name != "cache.lookup" || r.Body["event_name"] != nil || r.Body["event.name"] != nil {
			t.Errorf("captured record: %v", r)
		}
		r.Body[slog.MessageKey] = "filtered"
		send.Emit(ctx, r)
	}))
	check := func(level string, severity logs.SeverityNumber) {
		t.Helper()
		if len(records) != 1 {
			t.Fatalf("expected one record for %s, got %d", level, len(records))
		}
		entry := (<-records).ScopeLogs[0].LogRecords[0]
		checkCapturedLog(t, entry, severity, level, "filtered")
		attrs := values(entry.Attributes)
		body := groupFields(attrs, "body")
		if entry.EventName != "cache.lookup" || body["message"].GetStringValue() != "custom" || body["event.name"] != nil {
			t.Fatal(level, entry)
		}
	}
	logger := slog.New(mtelslog.New(emitter)).With("event_name", "cache.lookup", "event.name", "cache.lookup", "message", "custom")
	for _, tc := range []struct {
		level    slog.Level
		severity logs.SeverityNumber
	}{
		{-100, 1}, {-8, 1}, {slog.LevelDebug, 5}, {slog.LevelInfo, 9}, {1, 10},
		{slog.LevelWarn, 13}, {slog.LevelError, 17}, {15, 24}, {100, 24},
	} {
		logger.Log(t.Context(), tc.level, "lookup")
		check(tc.level.String(), tc.severity)
	}
	z := zap.New(mtelzap.New(emitter),
		zap.WithPanicHook(zapcore.WriteThenGoexit),
		zap.WithFatalHook(zapcore.WriteThenGoexit),
	).With(zap.String("event.name", "cache.lookup"), zap.String("message", "custom"))
	for _, tc := range []struct {
		level    zapcore.Level
		severity logs.SeverityNumber
	}{
		{zap.DebugLevel, 5}, {zap.InfoLevel, 9}, {zap.WarnLevel, 13}, {zap.ErrorLevel, 17},
		{zap.DPanicLevel, 21}, {zap.PanicLevel, 22}, {zap.FatalLevel, 23},
	} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			z.Log(tc.level, "lookup")
		}()
		<-done
		check(tc.level.CapitalString(), tc.severity)
	}
}

func TestEquivalentLogsToCollector(t *testing.T) {
	endpoint, records := logReceiver(t)
	send := httpSink(t, endpoint)
	emitter := mtel.New(nil, mtel.SinkFunc(func(ctx context.Context, record mtel.Record) {
		if _, ok := record.Source["instrumentation"]; ok || record.Body["level"] != "WARN" || record.Body["msg"] != "retry" {
			t.Fatal(record)
		}
		send.Emit(ctx, record)
	}))
	slog.New(mtelslog.New(emitter)).Warn("retry")
	zap.New(mtelzap.New(emitter)).Warn("retry")
	emitter.Event(t.Context(), "log", mtel.Fields{"level": "WARN", "msg": "retry"})
	for range 3 {
		entry := (<-records).ScopeLogs[0].LogRecords[0]
		if entry.EventName != "log" {
			t.Fatal(entry)
		}
		checkCapturedLog(t, entry, 13, "WARN", "retry")
	}
}

func TestExplicitEmptyValuesBlockLogDefaults(t *testing.T) {
	var captured []mtel.Fields
	app := mtel.New(nil, mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		captured = append(captured, r.Body)
	}))
	logger := slog.New(mtelslog.New(app))
	inputs := []any{nil, false, int64(0), ""}
	for _, value := range inputs {
		logger.Warn("retry", "level", value, "msg", value)
	}
	if len(captured) != len(inputs) {
		t.Fatal(captured)
	}
	for i, body := range captured {
		level, hasLevel := body["level"]
		msg, hasMsg := body["msg"]
		if len(body) != 2 || !hasLevel || !hasMsg || level != inputs[i] || msg != inputs[i] {
			t.Fatal(body)
		}
	}
}

func TestCapturedLogSurvivesJSON(t *testing.T) {
	endpoint, records := logReceiver(t)
	sink := httpSink(t, endpoint)
	var saved []byte
	app := mtel.New(nil, mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		data, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		saved = data
	}))
	slog.New(mtelslog.New(app)).Warn("retry", "level", false, "log.level", 0, "msg", "client", "error", io.EOF, "cause", context.DeadlineExceeded)
	var replay mtel.Record
	if err := json.Unmarshal(saved, &replay); err != nil {
		t.Fatal(err)
	}
	sink.Emit(t.Context(), replay)
	row := (<-records).ScopeLogs[0].LogRecords[0]
	attrs := values(row.Attributes)
	body := groupFields(attrs, "body")
	if _, ok := replay.Source["error_path"]; ok {
		t.Fatal(replay)
	}
	if _, ok := replay.Source["instrumentation"]; ok || len(replay.Body) != 6 {
		t.Fatal(replay)
	}
	if attrs["exception.type"].GetStringValue() != "*errors.errorString" || body["cause"].GetStringValue() != context.DeadlineExceeded.Error() {
		t.Fatal(row)
	}
	if row.SeverityText != "" || row.SeverityNumber != 0 || row.Body.GetStringValue() != "client" || attrs["exception.message"].GetStringValue() != "EOF" {
		t.Fatal(row)
	}
	if body["level"] == nil || body["level"].GetBoolValue() || body["log.level"] == nil || body["log.level"].GetDoubleValue() != 0 || body["msg"] != nil {
		t.Fatal(row)
	}
	delete(replay.Body, "level")
	replay.Body["msg"] = "edited"
	sink.Emit(t.Context(), replay)
	edited := (<-records).ScopeLogs[0].LogRecords[0]
	if edited.SeverityText != "" || edited.SeverityNumber != 0 || edited.Body.GetStringValue() != "edited" {
		t.Fatal(edited)
	}

}

func TestErrorFieldsToCollector(t *testing.T) {
	endpoint, records := logReceiver(t)
	processor := sdklog.NewBatchProcessor(httpExporter(t, endpoint))
	batch := opentelemetry.NewSinkFromProcessor(processor)
	emitter := mtel.New(nil, mtel.SinkFunc(func(ctx context.Context, r mtel.Record) {
		if payload, ok := r.Body["payload"].(mtel.Fields); ok {
			payload["cause"] = "filtered"
		}
		batch.Emit(ctx, r)
	}))
	business := mtel.With(mtel.With(t.Context(), "trace_id", "order-id"), "span_id", "stage-id")
	traceID, spanID := trace.TraceID{1}, trace.SpanID{2}
	ctx := trace.ContextWithSpanContext(business, trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: 0x81}))
	logger := slog.New(mtelslog.New(emitter))
	logger.WithGroup("payload").InfoContext(ctx, "handled", slog.Any("cause", errors.New("private")))
	zap.New(mtelzap.New(emitter), zap.AddStacktrace(zap.ErrorLevel)).Named("cache").With(mtelzap.Context(ctx), zap.Error(io.EOF)).Error("read", zap.String("error_type", "business"))
	logger.ErrorContext(ctx, "not an exception", "err", "timeout", "error.type", "domain", "error_type", "business", "exception.type", "custom", "http.method", "VERIFY")
	emitter.Event(business, "exception", mtel.Fields{"error.type": "domain", "error_type": "business", "exception.type": "custom", "trace_id": traceID.String(), "span_id": spanID.String()})
	if err := processor.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(records) != 4 {
		t.Fatal(len(records))
	}
	byMessage := make(map[string]*logs.ScopeLogs)
	for range 4 {
		scope := (<-records).ScopeLogs[0]
		byMessage[scope.LogRecords[0].Body.GetStringValue()] = scope
	}
	for i, msg := range []string{"handled", "read", "not an exception", "exception"} {
		scope := byMessage[msg]
		if scope == nil {
			t.Fatalf("missing %q in %v", msg, byMessage)
		}
		entry := scope.LogRecords[0]
		attrs := values(entry.Attributes)
		body := groupFields(attrs, "body")
		inherited := groupFields(attrs, "context")
		if attrs["error.type"] != nil || attrs["http.method"] != nil || inherited["trace_id"].GetStringValue() != "order-id" || inherited["span_id"].GetStringValue() != "stage-id" {
			t.Fatal(entry)
		}
		if len(entry.TraceId) != 0 || len(entry.SpanId) != 0 || entry.Flags != 0 {
			t.Fatal(entry)
		}
		switch i {
		case 0:
			payload := values(body["payload"].GetKvlistValue().GetValues())
			if payload["cause"].GetStringValue() != "filtered" || body["error_type"].GetStringValue() != "*errors.errorString" || attrs["exception.message"] != nil || attrs["exception.type"] != nil {
				t.Fatal(entry)
			}
		case 1:

			if body["error_type"] != nil || body["exception_type"] != nil {
				t.Fatal(entry)
			}
			if scope.Scope.Name != "cache" || attrs["exception.message"].GetStringValue() != "EOF" || body["error"] != nil || body["logger"] != nil || body["stacktrace"] != nil || attrs["exception.type"].GetStringValue() != "business" || attrs["exception.stacktrace"].GetStringValue() == "" {
				t.Fatal(scope)
			}
		default:
			if attrs["exception.type"] != nil || attrs["exception.message"] != nil || body["error.type"].GetStringValue() != "domain" || body["exception.type"].GetStringValue() != "custom" {
				t.Fatal(entry)
			}
		}
	}
}

func TestNativeSpanMetadataToCollector(t *testing.T) {
	endpoint, records := logReceiver(t)
	send := httpSink(t, endpoint)
	emitter := mtel.New(mtel.Fields{"service": "local", "cloud_region": "east"}, mtel.SinkFunc(func(ctx context.Context, r mtel.Record) {
		if r.Name == "exception" {
			r.Body["exception.message"] = "filtered"
		}
		send.Emit(ctx, r)
	}))
	limits := sdktrace.NewSpanLimits()
	limits.AttributeCountLimit = 5
	limits.EventCountLimit = 2
	limits.AttributePerEventCountLimit = 4
	limits.LinkCountLimit = 1
	limits.AttributePerLinkCountLimit = 1
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithRawSpanLimits(limits),
		sdktrace.WithResource(resource.NewWithAttributes("https://example.org/resource", attribute.String("service.name", "native"), attribute.Int("process.pid", 7))),
		sdktrace.WithSpanProcessor(opentelemetry.NewSpanProcessor(emitter)),
	)
	tracer := provider.Tracer("db.driver", trace.WithInstrumentationVersion("2.1"), trace.WithSchemaURL("https://example.org/scope"), trace.WithInstrumentationAttributes(attribute.String("driver", "sql")))
	state, err := trace.ParseTraceState("db=read")
	if err != nil {
		t.Fatal(err)
	}
	remote := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: 0x81, TraceState: state})
	ctx := trace.ContextWithRemoteSpanContext(t.Context(), remote)
	_, span := tracer.Start(ctx, "query", trace.WithAttributes(attribute.String("code.function.name", "driver.Query"), attribute.String("body", "shadow"), attribute.String("source.service", "other")))
	span.SetAttributes(attribute.String("error.type", "PlanError"), attribute.Float64("db.cost", 2), attribute.Int("dropped", 1))
	span.AddLink(trace.Link{SpanContext: remote})
	span.AddLink(trace.Link{SpanContext: remote, Attributes: []attribute.KeyValue{attribute.Int("index", 7), attribute.Int("dropped", 1)}})
	span.AddEvent("dropped")
	span.RecordError(errors.New("private"), trace.WithStackTrace(true))
	span.AddEvent("query.result", trace.WithAttributes(
		attribute.Bool("db.hit", true),
		attribute.Int("http.response.status_code", 200),
		attribute.ByteSlice("db.token", []byte{1, 2}),
		attribute.Int("dropped_attributes_count", 7),
		attribute.Int("dropped", 1),
	))
	span.End()
	if err := provider.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 {
		t.Fatal(len(records))
	}
	for _, name := range []string{"span", "exception", "query.result"} {
		res := <-records
		origin := values(res.Resource.Attributes)
		scope := res.ScopeLogs[0]
		entry := scope.LogRecords[0]
		attrs := values(entry.Attributes)
		body := groupFields(attrs, "body")
		local := groupFields(attrs, "source")
		if origin["cloud.region"].GetStringValue() != "east" {
			t.Fatal(res)
		}
		if name == "span" {
			if res.SchemaUrl != "https://example.org/resource" || origin["service.name"].GetStringValue() != "native" || origin["process.pid"].GetIntValue() != 7 {
				t.Fatal(res)
			}
			if scope.Scope.Name != "db.driver" || scope.Scope.Version != "2.1" || scope.SchemaUrl != "https://example.org/scope" || values(scope.Scope.Attributes)["driver"].GetStringValue() != "sql" {
				t.Fatal(scope)
			}
			if len(local) != 1 || local["service"].GetStringValue() != "local" {
				t.Fatal(entry)
			}
		} else if scope.Scope.Name != "monotelemetry" || origin["service.name"].GetStringValue() != "local" || local["component"].GetStringValue() != "db.driver" || local["trace_flags"] != nil {
			t.Fatal(res)
		}
		if entry.EventName != name || entry.ObservedTimeUnixNano == 0 || entry.Flags != uint32(span.SpanContext().TraceFlags()) || entry.SeverityNumber != 0 {
			t.Fatal(entry)
		}
		switch name {
		case "exception":
			if body["exception.message"].GetStringValue() != "filtered" || body["exception.stacktrace"].GetStringValue() == "" || body["exception.type"].GetStringValue() != "*errors.errorString" || attrs["error.type"] != nil {
				t.Fatal(entry)
			}
		case "query.result":
			if !body["db.hit"].GetBoolValue() || body["http.response.status_code"].GetIntValue() != 200 || body["db.token"].GetStringValue() != "AQI=" {
				t.Fatal(entry)
			}
			if local["dropped_attributes_count"].GetIntValue() != 1 || body["dropped_attributes_count"].GetIntValue() != 7 || entry.DroppedAttributesCount != 0 {
				t.Fatal(entry)
			}
		case "span":
			original := values(body["attributes"].GetKvlistValue().GetValues())
			if len(original) != 2 || original["source.service"].GetStringValue() != "other" || body["dropped_attributes_count"] != nil || original["body"].GetStringValue() != "shadow" || attrs["code.function.name"].GetStringValue() != "driver.Query" || body["trace_state"].GetStringValue() != "db=read" {
				t.Fatal(entry)
			}
			if body["status"].GetStringValue() != "unset" || attrs["error.type"].GetStringValue() != "PlanError" || attrs["db.cost"].GetDoubleValue() != 2 || attrs["dropped_attributes_count"].GetIntValue() != 1 || entry.DroppedAttributesCount != 0 || body["dropped_links_count"].GetIntValue() != 1 || body["dropped_events_count"].GetIntValue() != 1 {
				t.Fatal(entry)
			}
			links := body["links"].GetArrayValue().GetValues()
			if len(links) != 1 {
				t.Fatal(entry)
			}
			link := values(links[0].GetKvlistValue().GetValues())
			if link["trace_state"].GetStringValue() != "db=read" || link["trace_flags"].GetIntValue() != 0x81 || link["dropped_attributes_count"].GetIntValue() != 1 {
				t.Fatal(entry)
			}
		}
	}
}

func TestConfiguredSourceWinsOverCallsite(t *testing.T) {
	endpoint, records := logReceiver(t)
	emitter := mtel.New(mtel.Fields{"component": "app", "code_location": "client.go:42"}, httpSink(t, endpoint))
	emitter.Event(t.Context(), "file.saved", mtel.Fields{"component": "payload"})
	slog.New(mtelslog.New(emitter)).WarnContext(t.Context(), "saved")
	for range 2 {
		log := (<-records).ScopeLogs[0].LogRecords[0]
		attrs := values(log.Attributes)
		if attrs["source.component"].GetStringValue() != "app" || attrs["code.file.path"].GetStringValue() != "client.go" || attrs["code.line.number"].GetIntValue() != 42 || attrs["source.location"] != nil {
			t.Fatal(log)
		}
		if log.EventName == "file.saved" && attrs["body.component"].GetStringValue() != "payload" {
			t.Fatal(log)
		}
		if log.EventName == "log" && !strings.HasSuffix(attrs["code.function.name"].GetStringValue(), ".TestConfiguredSourceWinsOverCallsite") {
			t.Fatal(log)
		}
	}
}

func TestSourceMappingToCollector(t *testing.T) {
	endpoint, records := logReceiver(t)
	sink := httpSink(t, endpoint)
	emitter := mtel.New(mtel.Fields{
		"service": "catalog", "service_version": "2.4.1", "service_instance_id": "worker-1",
		"environment": "prod", "cloud_availability_zone": "east-1a", "host": "node", "process_id": "0531",
		"k8s_cluster": "app", "k8s_namespace": "shop", "k8s_pod": "catalog-0", "k8s_container": "api",
		"cluster":   "orders",
		"component": "default", "code_location": "default.go:1",
	}, sink)
	for i, location := range []string{"C:/work/catalog.go:75", "", ":42", "server.go:0", "server.go:-1", "server.go:line", "server.go:5:6"} {
		origin := mtel.Fields{"code_location": location, "component": "user"}
		if i == 1 {
			origin["process_id"] = "0"
		} else if i != 0 {
			origin["process_id"] = "invalid"
		}
		emitter.Capture(t.Context(), mtel.Record{Name: "product.read", Source: origin})
		res := <-records
		resource := values(res.Resource.Attributes)
		entry := res.ScopeLogs[0].LogRecords[0]
		attrs := values(entry.Attributes)
		source := groupFields(attrs, "source")
		if source["service"] != nil || source["component"].GetStringValue() != "user" || attrs["code.function.name"] != nil {
			t.Fatal(entry)
		}
		if i != 0 {
			if source["code_location"].GetStringValue() != location || source["process_id"].GetStringValue() != origin["process_id"] || attrs["code.file.path"] != nil || attrs["code.line.number"] != nil || resource["process.pid"] != nil {
				t.Fatal(res)
			}
			continue
		}
		if len(source) != 2 || source["cluster"].GetStringValue() != "orders" {
			t.Fatal(entry)
		}
		if attrs["code.file.path"].GetStringValue() != "C:/work/catalog.go" || attrs["code.line.number"].GetIntValue() != 75 || resource["process.pid"].GetIntValue() != 531 {
			t.Fatal(res)
		}
		for key, want := range map[string]string{
			"service.name": "catalog", "service.version": "2.4.1", "service.instance.id": "worker-1",
			"deployment.environment.name": "prod", "cloud.availability_zone": "east-1a", "host.name": "node",
			"k8s.cluster.name": "app", "k8s.namespace.name": "shop", "k8s.pod.name": "catalog-0", "k8s.container.name": "api",
		} {
			if resource[key].GetStringValue() != want {
				t.Fatal(key, res)
			}
		}
	}
}

func TestOTLPPreservesSiblingsOfInvalidFields(t *testing.T) {
	endpoint, records := logReceiver(t)
	app := mtel.New(mtel.Fields{"bad": make(chan int), "service": "files"}, httpSink(t, endpoint))
	cycle := map[string]any{}
	cycle["loop"] = cycle
	app.Event(t.Context(), "saved", mtel.Fields{"ok": true, "bad": cycle})
	app.Shutdown(t.Context())
	if len(records) != 1 {
		t.Fatal(len(records))
	}
	res := <-records
	entry := res.ScopeLogs[0].LogRecords[0]
	attrs := values(entry.Attributes)
	if !attrs["body.ok"].GetBoolValue() || values(res.Resource.Attributes)["service.name"].GetStringValue() != "files" {
		t.Fatal(res)
	}
	for _, key := range []string{"source.bad", "body.bad"} {
		if v, ok := attrs[key]; !ok || v.GetValue() != nil {
			t.Fatal(key, entry)
		}
	}
}

func TestTypedSourceAndLogKeepInputsAcrossSinks(t *testing.T) {
	endpoint, records := logReceiver(t)
	send := httpSink(t, endpoint)
	input := mtel.Fields{
		"deployment_environment": "development", "location": "rack:12", "version": "protocol-v1",
		"instance_id": "i1", "region": "north", "zone": "private",
		"service": "local", "service.name": "otel", "env": "sandbox", "cloud_region": false, "process_id": 42,
		"node":    mtel.Fields{"roles": []string{"worker"}, "active": true},
		"cluster": "orders", "namespace": "billing", "pod": "group-a", "container": "invoices",
	}
	emitter := mtel.New(input, mtel.SinkFunc(func(ctx context.Context, record mtel.Record) {
		send.Emit(ctx, record)
		if record.Source["process_id"] != 42 || record.Source["service.name"] != "otel" || record.Body["msg"] != "saved" {
			t.Fatal(record)
		}
	}))
	slog.New(mtelslog.New(emitter)).WarnContext(t.Context(), "saved", "tries", 2)
	res := <-records
	resource := values(res.Resource.Attributes)
	if resource["service.name"].GetStringValue() != "otel" || resource["process.pid"].GetIntValue() != 42 || resource["cloud.region"] != nil {
		t.Fatal(res)
	}
	entry := res.ScopeLogs[0].LogRecords[0]
	checkCapturedLog(t, entry, 13, "WARN", "saved")
	attrs := values(entry.Attributes)
	local := groupFields(attrs, "source")
	if resource["deployment.environment.name"] != nil || local["env"].GetStringValue() != "sandbox" {
		t.Fatal(res)
	}
	for _, key := range []string{"deployment_environment", "location", "version", "instance_id", "region", "zone"} {
		if local[key].GetStringValue() != input[key] {
			t.Fatal(key, res)
		}
	}
	for _, key := range []string{"cluster", "namespace", "pod", "container"} {
		if resource["k8s."+key+".name"] != nil || local[key].GetStringValue() != input[key] {
			t.Fatal(key, res)
		}
	}
	node := values(local["node"].GetKvlistValue().GetValues())
	if local["service.name"] != nil || local["process_id"] != nil || local["service"].GetStringValue() != "local" || local["cloud_region"] == nil || local["cloud_region"].GetBoolValue() || !node["active"].GetBoolValue() || node["roles"].GetArrayValue().GetValues()[0].GetStringValue() != "worker" {
		t.Fatal(entry)
	}
}

func TestSharedZapContextsToCollector(t *testing.T) {
	endpoint, records := logReceiver(t)
	sink := httpSink(t, endpoint)
	emitter := mtel.New(nil, sink)
	logger := zap.New(mtelzap.New(emitter))
	request := func(id string, n byte) context.Context {
		sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{n}, SpanID: trace.SpanID{n}, TraceFlags: 1})
		ctx := trace.ContextWithSpanContext(t.Context(), sc)
		return mtel.With(ctx, "post_id", id)
	}
	bound := logger.With(mtelzap.Context(request("P42", 1)))
	ctx, cancel := context.WithCancel(request("P43", 2))
	cancel()
	bound.Info("overridden", mtelzap.Context(ctx))
	bound.Info("bound")
	logger.Info("unbound", zap.Skip())
	slog.New(mtelslog.New(emitter)).WarnContext(ctx, "canceled", "latency", math.NaN(), "nested", slog.GroupValue(slog.Any("channel", make(chan int))))
	logger.Warn("canceled", mtelzap.Context(ctx), zap.Float64("latency", math.NaN()), zap.Namespace("nested"), zap.Int("tries", 3), zap.Reflect("channel", make(chan int)), zap.Float32("rate", float32(math.Inf(1))))
	if len(records) != 5 {
		t.Fatal(len(records))
	}
	for i, id := range []string{"P43", "P42", "", "P43", "P43"} {
		row := (<-records).ScopeLogs[0].LogRecords[0]
		attrs := values(row.Attributes)
		fields := groupFields(attrs, "context")
		body := groupFields(attrs, "body")
		if fields["post_id"].GetStringValue() != id || body[""] != nil {
			t.Fatal(row)
		}
		if id == "" {
			if len(row.TraceId)+len(row.SpanId)+len(fields) != 0 {
				t.Fatal(row)
			}
			continue
		}
		n := []byte{2, 1, 0, 2, 2}[i]
		traceID, spanID := trace.TraceID{n}, trace.SpanID{n}
		if !bytes.Equal(row.TraceId, traceID[:]) || !bytes.Equal(row.SpanId, spanID[:]) || row.Flags != 1 {
			t.Fatal(row)
		}
		if i >= 3 {
			nested := values(body["nested"].GetKvlistValue().GetValues())
			if i == 4 && (nested["tries"].GetIntValue() != 3 || !strings.HasPrefix(nested["rate"].GetStringValue(), "!ERROR:")) {
				t.Fatal(row)
			}
			for _, field := range []string{body["latency"].GetStringValue(), nested["channel"].GetStringValue()} {
				if !strings.HasPrefix(field, "!ERROR:") {
					t.Fatal(row)
				}
			}
		}
	}
}

func TestErrorFieldCollisionsToCollector(t *testing.T) {
	endpoint, records := logReceiver(t)
	sink := httpSink(t, endpoint)
	emitter := mtel.New(nil, mtel.SinkFunc(func(ctx context.Context, r mtel.Record) {
		if r.Name == "log" {
			if r.Body["exception_type"] != "custom" || r.Body["error_type"] != "business" || r.Body["msg"] != "note" || r.Body["level"] != "user" {
				t.Fatal(r)
			}
		}
		if r.Body["remove"] == true {
			delete(r.Body, "error")
		}
		sink.Emit(ctx, r)
	}))
	logger := slog.New(mtelslog.New(emitter))
	for _, msg := range []string{"keep", "remove"} {
		logger.ErrorContext(t.Context(), msg, "remove", msg == "remove", "error", io.EOF, "error_type", "business", "exception_type", "custom", "msg", "note", "level", "user")
	}
	input := mtel.Fields{"error": io.EOF, "error_type": "business", "exception_type": "custom"}
	emitter.Event(t.Context(), "document.read", input)
	if len(records) != 3 || input["error"] != io.EOF {
		t.Fatal(len(records), input)
	}
	for i := range 3 {
		row := (<-records).ScopeLogs[0].LogRecords[0]
		attrs := values(row.Attributes)
		body := groupFields(attrs, "body")
		if body["exception_type"].GetStringValue() != "custom" {
			t.Fatal(row)
		}
		if i < 2 {
			if row.SeverityNumber != 0 || row.SeverityText != "" || row.Body.GetStringValue() != "note" || body["level"].GetStringValue() != "user" {
				t.Fatal(row)
			}
		}
		if i != 1 {
			if attrs["exception.type"].GetStringValue() != "business" || attrs["exception.message"].GetStringValue() != "EOF" || body["error_type"] != nil {
				t.Fatal(row)
			}
		} else if body["error_type"].GetStringValue() != "business" {
			t.Fatal(row)
		} else if attrs["exception.type"] != nil || attrs["exception.message"] != nil {
			t.Fatal(row)
		}
		if i == 2 && (body["error"] != nil || row.SeverityNumber != 0) {
			t.Fatal(row)
		}
	}
}

func TestZapConflictingKeysToCollector(t *testing.T) {
	endpoint, records := logReceiver(t)
	send := httpSink(t, endpoint)
	app := mtel.New(nil, mtel.SinkFunc(func(ctx context.Context, r mtel.Record) {
		if r.Body["logger"] != "field" || r.Body["stacktrace"] != "app" || r.Body["extra"] != "original" {
			t.Fatal(r)
		}
		send.Emit(ctx, r)
	}))
	logger := zap.New(mtelzap.New(app), zap.AddStacktrace(zap.ErrorLevel)).Named("worker")
	logger.Error("read", zap.NamedError("msg", io.EOF), zap.String("logger", "field"), zap.String("stacktrace", "app"), zap.String("extra", "original"))
	scope := (<-records).ScopeLogs[0]
	record := scope.LogRecords[0]
	checkCapturedLog(t, record, 17, "ERROR", "EOF")
	attrs := values(record.Attributes)
	body := groupFields(attrs, "body")

	if scope.Scope.Name != "field" || attrs["exception.message"] != nil || attrs["exception.stacktrace"] != nil {
		t.Fatal(scope)
	}
	if body["stacktrace"].GetStringValue() != "app" || body["extra"].GetStringValue() != "original" {
		t.Fatal(record)
	}
}

func TestFlushDrainsProcessorAndKeepsItOpen(t *testing.T) {
	endpoint, records := logReceiver(t)
	processor := sdklog.NewBatchProcessor(httpExporter(t, endpoint), sdklog.WithExportInterval(time.Hour))
	defer processor.Shutdown(context.Background())
	app := mtel.New(nil, opentelemetry.NewSinkFromProcessor(processor))
	for _, name := range []string{"file.saved", "file.indexed"} {
		app.Event(t.Context(), name, nil)
		app.Flush(t.Context())
		select {
		case batch := <-records:
			if got := batch.ScopeLogs[0].LogRecords[0].EventName; got != name {
				t.Fatalf("got %s, want %s", got, name)
			}
		default:
			t.Fatal("processor still has pending records")
		}
	}
}

func TestReplayUsesOnlyCapturedSpanFields(t *testing.T) {
	endpoint, records := logReceiver(t)
	var events []mtel.Record
	app := mtel.New(nil, mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		events = append(events, r)
	}))
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(opentelemetry.NewSpanProcessor(app)))
	defer provider.Shutdown(context.Background())
	tracer := provider.Tracer("store", trace.WithInstrumentationVersion("1.0"))
	_, original := tracer.Start(t.Context(), "save")
	original.AddEvent("read")
	original.End()
	if len(events) != 2 {
		t.Fatal(events)
	}
	ctx, other := tracer.Start(t.Context(), "replay")
	defer other.End()
	sink := mtel.MapSink(opentelemetry.SpanContextSink(httpSink(t, endpoint)), func(_ context.Context, r mtel.Record) mtel.Record {
		r.Source["component"] = "edited"
		r.Body["count"] = uint64(42)
		r.Body["offset"] = int32(-2)
		return r
	})
	for _, event := range events {
		data, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		var r mtel.Record
		if err := json.Unmarshal(data, &r); err != nil {
			t.Fatal(err)
		}
		sink.Emit(ctx, r)
		group := (<-records).ScopeLogs[0]
		entry := group.LogRecords[0]
		id := original.SpanContext().SpanID()
		if !bytes.Equal(entry.SpanId, id[:]) {
			t.Fatal(group)
		}
		attrs := values(entry.Attributes)
		if event.Name == "span" {
			if group.Scope.Name != "edited" || group.Scope.Version != "1.0" || entry.Flags != uint32(original.SpanContext().TraceFlags()) {
				t.Fatal(group)
			}
		} else if _, ok := event.Source["trace_flags"]; ok || group.Scope.Name != "monotelemetry" || attrs["source.component"].GetStringValue() != "edited" || entry.Flags != 0 {
			t.Fatal(group)
		}
		if attrs["body.count"].GetIntValue() != 42 || attrs["body.offset"].GetIntValue() != -2 {
			t.Fatal(entry)
		}
		delete(r.Context, "span_id")
		sink.Emit(ctx, r)
		entry = (<-records).ScopeLogs[0].LogRecords[0]
		if len(entry.TraceId) != 0 || len(entry.SpanId) != 0 {
			t.Fatal(entry)
		}
	}
}

func TestExportUsesIDsAsAPairRegardlessOfSourceFlags(t *testing.T) {
	endpoint, records := logReceiver(t)
	sink := httpSink(t, endpoint)
	active := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: 1})
	ctx := trace.ContextWithSpanContext(t.Context(), active)
	for _, fields := range []map[string]string{
		nil, {"trace_id": active.TraceID().String()}, {"trace_id": active.TraceID().String(), "span_id": "0000000000000000"},
	} {
		sink.Emit(ctx, mtel.Record{Name: "read", Body: mtel.Fields{"rows": 4}, Source: mtel.Fields{"trace_flags": 0}, Context: fields})
		entry := (<-records).ScopeLogs[0].LogRecords[0]
		attrs := values(entry.Attributes)
		if attrs["source.trace_flags"] == nil || attrs["body.rows"].GetIntValue() != 4 {
			t.Fatal(entry)
		}
		if fields == nil {
			if entry.Flags != 1 || len(entry.SpanId) == 0 || len(entry.TraceId) == 0 {
				t.Fatal(entry)
			}
		} else if entry.Flags != 0 || len(entry.SpanId) != 0 || len(entry.TraceId) != 0 || attrs["context.trace_id"] == nil {
			t.Fatal(entry)
		}
	}
}

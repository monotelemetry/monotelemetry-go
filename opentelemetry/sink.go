// Package opentelemetry exports events as OpenTelemetry logs and captures spans as events.
package opentelemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/internal/bridge"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/trace"
)

var aliases = map[string]string{
	"service":                 "service.name",
	"service_version":         "service.version",
	"service_instance_id":     "service.instance.id",
	"environment":             "deployment.environment.name",
	"cloud_region":            "cloud.region",
	"cloud_availability_zone": "cloud.availability_zone",
	"host":                    "host.name",
	"process_id":              "process.pid",
	"k8s_cluster":             "k8s.cluster.name",
	"k8s_namespace":           "k8s.namespace.name",
	"k8s_pod":                 "k8s.pod.name",
	"k8s_container":           "k8s.container.name",
}

func codeLocation(location string) (string, int64) {
	i := strings.LastIndexByte(location, ':')
	if i <= 0 {
		return "", 0
	}
	file := location[:i]
	line, err := strconv.ParseUint(location[i+1:], 10, 63)
	if err != nil || line == 0 || strings.TrimSpace(file) == "" || strings.HasSuffix(file, ":") {
		return "", 0
	}
	if j := strings.LastIndexByte(file, ':'); j >= 0 {
		if _, err := strconv.ParseUint(file[j+1:], 10, 64); err == nil {
			return "", 0
		}
	}
	return file, int64(line)
}

type stream struct {
	processor sdklog.Processor
	mu        sync.Mutex
	resource  *resource.Resource
	provider  log.LoggerProvider
}

// NewSink sends events through a caller-owned log provider. Flush and shut down the provider separately.
func NewSink(provider log.LoggerProvider) mtel.Sink {
	return &stream{provider: provider}
}

// NewSinkFromProcessor uses source fields to build log resources for the supplied processor. The caller owns its shutdown.
func NewSinkFromProcessor(processor sdklog.Processor) mtel.Sink {
	return &stream{processor: processor}
}

func (s *stream) Flush(ctx context.Context) {
	if s.processor != nil && s.processor.ForceFlush(ctx) != nil {
		bridge.Warn("OpenTelemetry sink flush failed")
	}
}

func (s *stream) logger(res *resource.Resource, scope string, opts []log.LoggerOption) log.Logger {
	var provider log.LoggerProvider
	if s.processor == nil {
		provider = s.provider
	} else {
		s.mu.Lock()
		if s.provider == nil || s.resource.SchemaURL() != res.SchemaURL() || !s.resource.Equal(res) {
			s.resource = res
			s.provider = sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(s.processor), sdklog.WithAttributeCountLimit(-1))
		}
		provider = s.provider
		s.mu.Unlock()
	}
	return provider.Logger(scope, opts...)
}

func severity(level string) log.Severity {
	switch strings.ToLower(level) {
	case "dpanic":
		return log.SeverityFatal
	case "panic":
		return log.SeverityFatal2
	case "fatal":
		return log.SeverityFatal3
	}
	var parsed slog.Level
	if err := parsed.UnmarshalText([]byte(level)); err != nil {
		return log.SeverityUndefined
	}
	return log.Severity(9 + max(-8, min(15, parsed)))
}

func jsonFields(fields mtel.Fields) (map[string]any, error) {
	if len(fields) == 0 {
		return nil, nil
	}
	data, err := bridge.Marshal(fields)
	if err != nil {
		return nil, err
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var result map[string]any
	err = d.Decode(&result)
	return result, err
}

func resourceFields(local map[string]any, detected map[string]any) map[string]any {
	res := make(map[string]any, len(detected))
	maps.Copy(res, detected)
	for key, canonical := range aliases {
		for _, candidate := range []string{canonical, key} {
			var v any
			if key == "process_id" {
				var text string
				switch x := local[candidate].(type) {
				case json.Number:
					text = x.String()
				case string:
					text = x
				}
				pid, err := strconv.ParseUint(text, 10, 63)
				if err != nil || pid == 0 {
					continue
				}
				v = int64(pid)
			} else {
				text, ok := local[candidate].(string)
				if !ok || strings.TrimSpace(text) == "" {
					continue
				}
				v = text
			}
			current, _ := res[canonical].(string)
			if res[canonical] == nil || (key == "service" && strings.HasPrefix(current, "unknown_service:")) {
				res[canonical] = v
			}
			if res[canonical] == v {
				delete(local, candidate)
			}
		}
	}
	return res
}

func takeError(fields map[string]any, path []any) (string, bool) {
	key, ok := path[0].(string)
	if !ok {
		return "", false
	}
	if len(path) == 1 {
		message, ok := fields[key].(string)
		if ok {
			delete(fields, key)
		}
		return message, ok
	}
	nested, _ := fields[key].(map[string]any)
	message, ok := takeError(nested, path[1:])
	if ok && len(nested) == 0 {
		delete(fields, key)
	}
	return message, ok
}

func spanSummary(r mtel.Record) bool {
	_, hasSpanName := r.Body["span_name"].(string)
	_, hasKind := r.Body["kind"].(string)
	return r.Name == "span" && hasSpanName && hasKind
}

func spanEvent(r mtel.Record) bool {
	switch r.Source["trace_flags"].(type) {
	case int, int64, uint8, float64, json.Number:
		return true
	}
	return false
}

func (s *stream) Emit(ctx context.Context, r mtel.Record) {
	var record log.Record
	record.SetTimestamp(r.Time)
	record.SetObservedTimestamp(time.Now())
	record.SetEventName(r.Name)
	record.SetBody(attribute.StringValue(r.Name))
	local, err := jsonFields(r.Source)
	if err != nil {
		bridge.Warn("OpenTelemetry dropped an event because source encoding failed")
		return
	}
	summary := spanSummary(r)
	isSpanEvent := !summary && spanEvent(r)
	captured := isSpanEvent || summary
	var body map[string]any
	if captured {
		body = maps.Clone(map[string]any(r.Body))
	} else {
		body, err = jsonFields(r.Body)
		if err != nil {
			bridge.Warn("OpenTelemetry dropped an event because body encoding failed")
			return
		}
	}
	var res *resource.Resource
	if s.processor != nil {
		var detected map[string]any
		var schema string
		if captured {
			if resourceFields, ok := local["resource"].(map[string]any); ok {
				detected = resourceFields
				delete(local, "resource")
			}
			if u, ok := local["resource_schema_url"].(string); ok {
				schema = u
				delete(local, "resource_schema_url")
			}
		}
		source := resourceFields(local, detected)
		res = resource.NewWithAttributes(schema, toAttributes(source)...)
	}
	fields := maps.Clone(r.Context)
	sc := trace.SpanContextFromContext(ctx)
	if captured {
		sc = trace.SpanContext{}
		flags := local
		if summary {
			flags = body
		}
		traceID, tErr := trace.TraceIDFromHex(fields["trace_id"])
		spanID, sErr := trace.SpanIDFromHex(fields["span_id"])
		raw, err := json.Marshal(flags["trace_flags"])
		n, parseErr := strconv.ParseUint(string(raw), 10, 8)
		if parseErr == nil && err == nil && tErr == nil && sErr == nil {
			sc = trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.TraceFlags(n)})
			delete(flags, "trace_flags")
		}
	}
	if sc.IsValid() {
		if fields["trace_id"] == sc.TraceID().String() {
			delete(fields, "trace_id")
		}
		if fields["span_id"] == sc.SpanID().String() {
			delete(fields, "span_id")
		}
	}
	attrs := make(map[string]any, len(body)+len(local)+len(fields))
	scope := "monotelemetry"
	take := func(key string) (string, bool) {
		value, ok := body[key].(string)
		if ok {
			delete(body, key)
		}
		return value, ok
	}
	message, hasMessage := body[slog.MessageKey].(string)
	if parts, ok := local["error_path"].([]any); ok && len(parts) > 0 {
		delete(local, "error_path")
		if msg, ok := takeError(body, parts); ok {
			attrs["exception.message"] = msg
			if kind, ok := take("error_type"); ok {
				attrs["exception.type"] = kind
			}
			if stack, ok := take("stacktrace"); ok {
				attrs["exception.stacktrace"] = stack
			}
		}
	}
	level, _ := body[slog.LevelKey].(string)
	if number := severity(level); number != log.SeverityUndefined {
		record.SetSeverity(number)
		record.SetSeverityText(level)
		delete(body, slog.LevelKey)
	}
	if hasMessage {
		record.SetBody(attribute.StringValue(message))
		delete(body, slog.MessageKey)
	}
	var opts []log.LoggerOption
	if captured {
		if component, ok := local["component"].(string); ok && component != "" {
			scope = component
			delete(local, "component")
			if v, ok := local["scope_version"].(string); ok {
				opts = append(opts, log.WithInstrumentationVersion(v))
				delete(local, "scope_version")
			}
			if u, ok := local["scope_schema_url"].(string); ok {
				opts = append(opts, log.WithSchemaURL(u))
				delete(local, "scope_schema_url")
			}
			if a, ok := local["scope_attributes"].(map[string]any); ok {
				opts = append(opts, log.WithInstrumentationAttributes(toAttributes(a)...))
				delete(local, "scope_attributes")
			}
		}
	} else if logger, ok := body["logger"].(string); ok && logger != "" && (hasMessage || record.Severity() != log.SeverityUndefined) {
		scope = logger
		delete(body, "logger")
	}
	if captured {
		original := body
		if isSpanEvent {
			if count, ok := local["dropped_attributes_count"].(json.Number); ok {
				delete(local, "dropped_attributes_count")
				attrs["dropped_attributes_count"] = count
			}
		} else {
			if count, ok := body["dropped_attributes_count"]; ok {
				attrs["dropped_attributes_count"] = count
				delete(body, "dropped_attributes_count")
			}
			original, _ = body["attributes"].(map[string]any)
			original = maps.Clone(original)
			if original != nil {
				body["attributes"] = original
			}
		}
		for k, v := range original {
			prefix, field, _ := strings.Cut(k, ".")
			_, bodyKey := body[field]
			_, sourceKey := local[field]
			_, contextKey := r.Context[field]
			if k == "" || k == "body" || k == "context" || k == "source" || k == "body.attributes" ||
				(prefix == "body" && !isSpanEvent && bodyKey) ||
				(prefix == "source" && sourceKey) || (prefix == "context" && contextKey) {
				continue
			}
			if _, exists := attrs[k]; !exists {
				attrs[k] = v
				delete(original, k)
			}
		}
		if !isSpanEvent && original != nil && len(original) == 0 {
			delete(body, "attributes")
		}
	}
	location, _ := local["code_location"].(string)
	if file, line := codeLocation(location); line > 0 {
		if _, ok := attrs["code.file.path"]; !ok {
			attrs["code.file.path"] = file
		}
		if _, ok := attrs["code.line.number"]; !ok {
			attrs["code.line.number"] = line
		}
		if attrs["code.file.path"] == file && attrs["code.line.number"] == line {
			delete(local, "code_location")
		}
		if fn, ok := local["function"].(string); ok {
			delete(local, "function")
			attrs["code.function.name"] = fn
		}
	}
	for k, v := range body {
		if _, exists := attrs["body."+k]; !exists {
			attrs["body."+k] = v
		}
	}
	for k, v := range local {
		attrs["source."+k] = v
	}
	for k, v := range fields {
		attrs["context."+k] = v
	}
	record.AddAttributes(toAttributes(attrs)...)
	logger := s.logger(res, scope, opts)
	ctx = context.WithValue(context.Background(), bridge.Suppress{}, true)
	if sc.IsValid() {
		ctx = trace.ContextWithSpanContext(ctx, sc)
	}
	logger.Emit(ctx, record)
}

func toAttributes[T any](m map[string]T) []attribute.KeyValue {
	out := make([]attribute.KeyValue, 0, len(m))
	for key, v := range m {
		out = append(out, attribute.KeyValue{Key: attribute.Key(key), Value: value(v)})
	}
	return out
}

func value(v any) attribute.Value {
	switch x := v.(type) {
	case string:
		return attribute.StringValue(x)
	case bool:
		return attribute.BoolValue(x)
	case int:
		return attribute.IntValue(x)
	case float64:
		return attribute.Float64Value(x)
	case []byte:
		return attribute.ByteSliceValue(x)
	case int64:
		return attribute.Int64Value(x)
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return attribute.Int64Value(n)
		}
		if f, err := x.Float64(); err == nil && strings.ContainsAny(string(x), ".eE") {
			return attribute.Float64Value(f)
		}
		return attribute.StringValue(x.String())
	case mtel.Fields:
		return attribute.MapValue(toAttributes(x)...)
	case map[string]string:
		return attribute.MapValue(toAttributes(x)...)
	case map[string]any:
		return attribute.MapValue(toAttributes(x)...)
	}
	list := reflect.ValueOf(v)
	switch list.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return attribute.Int64Value(list.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return value(json.Number(strconv.FormatUint(list.Uint(), 10)))
	case reflect.Float32, reflect.Float64:
		return attribute.Float64Value(list.Float())
	case reflect.Slice, reflect.Array:
		a := make([]attribute.Value, list.Len())
		for i := range a {
			a[i] = value(list.Index(i).Interface())
		}
		return attribute.SliceValue(a...)
	}
	if v != nil {
		encoded, err := jsonFields(mtel.Fields{"value": v})
		if err == nil {
			return value(encoded["value"])
		}
	}
	return attribute.Value{}
}

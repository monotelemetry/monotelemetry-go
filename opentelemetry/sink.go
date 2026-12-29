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

func (s *stream) logger(res *resource.Resource, scope string, span bridge.Span) log.Logger {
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
	return provider.Logger(scope, log.WithInstrumentationVersion(span.Version), log.WithSchemaURL(span.ScopeSchema), log.WithInstrumentationAttributes(toAttributes(span.ScopeAttributes)...))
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

func takeError(fields map[string]any, path []string) (string, bool) {
	key := path[0]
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

func (s *stream) Emit(ctx context.Context, r mtel.Record) {
	var record log.Record
	record.SetTimestamp(r.Time)
	record.SetObservedTimestamp(time.Now())
	record.SetEventName(r.Name)
	record.SetBody(attribute.StringValue(r.Name))
	span, isSpan := ctx.Value(bridge.SpanKey{}).(bridge.Span)
	local, err := jsonFields(r.Source)
	if err != nil {
		bridge.Warn("OpenTelemetry dropped an event because source encoding failed")
		return
	}
	var res *resource.Resource
	if s.processor != nil {
		source := resourceFields(local, span.Resource)
		res = resource.NewWithAttributes(span.ResourceSchema, toAttributes(source)...)
	}
	var body map[string]any
	if isSpan {
		body = maps.Clone(map[string]any(r.Body))
	} else {
		body, err = jsonFields(r.Body)
		if err != nil {
			bridge.Warn("OpenTelemetry dropped an event because body encoding failed")
			return
		}
	}
	fields := maps.Clone(r.Context)
	sc := trace.SpanContextFromContext(ctx)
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
	if native, captured := ctx.Value(bridge.LogKey{}).(bridge.Log); captured {
		take := func(key string) (string, bool) {
			if value, ok := native.Overrides[key]; ok {
				return value, true
			}
			value, ok := body[key].(string)
			if ok {
				delete(body, key)
			}
			return value, ok
		}
		if level, ok := take(slog.LevelKey); ok {
			record.SetSeverity(severity(level))
			record.SetSeverityText(level)
		}
		if msg, ok := take(slog.MessageKey); ok {
			record.SetBody(attribute.StringValue(msg))
		}
		if native.Named {
			if name, ok := take("logger"); ok {
				scope = name
			}
		}
		if len(native.ErrorPath) > 0 {
			if msg, ok := takeError(body, native.ErrorPath); ok {
				attrs["exception.message"] = msg
				if kind, ok := take("error_type"); ok {
					attrs["exception.type"] = kind
				}
				if native.Stack {
					if stack, ok := take("stacktrace"); ok {
						attrs["exception.stacktrace"] = stack
					}
				}
			}
		}
	}
	if isSpan {
		scope = span.Scope
		if scope != "" && local["component"] == scope {
			delete(local, "component")
		}
		if span.DroppedAttributes > 0 {
			attrs["dropped_attributes_count"] = span.DroppedAttributes
		}
		original := body
		if !span.Event {
			if sc.IsValid() && body["trace_flags"] == int(sc.TraceFlags()) {
				delete(body, "trace_flags")
			}
			if body["dropped_attributes_count"] == span.DroppedAttributes {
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
				(prefix == "body" && !span.Event && bodyKey) ||
				(prefix == "source" && sourceKey) || (prefix == "context" && contextKey) {
				continue
			}
			if _, exists := attrs[k]; !exists {
				attrs[k] = v
				delete(original, k)
			}
		}
		if !span.Event && original != nil && len(original) == 0 {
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
		if fn, ok := ctx.Value(bridge.FunctionKey{}).(string); ok {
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
	logger := s.logger(res, scope, span)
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
	if list := reflect.ValueOf(v); list.Kind() == reflect.Slice {
		a := make([]attribute.Value, list.Len())
		for i := range a {
			a[i] = value(list.Index(i).Interface())
		}
		return attribute.SliceValue(a...)
	}
	return attribute.Value{}
}

package otlp

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/trace"
)

var aliases = map[string]string{
	"service": "service.name", "version": "service.version", "instance_id": "service.instance.id",
	"region": "cloud.region", "env": "deployment.environment.name", "zone": "cloud.availability_zone",
	"host": "host.name", "process_id": "process.pid", "cluster": "k8s.cluster.name",
	"namespace": "k8s.namespace.name", "pod": "k8s.pod.name", "container": "k8s.container.name",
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
	provider  *sdklog.LoggerProvider
}

func (s *stream) logger(res *resource.Resource, scope string, span bridge.Span) log.Logger {
	s.mu.Lock()
	if s.provider == nil || s.resource.SchemaURL() != res.SchemaURL() || !s.resource.Equal(res) {
		s.resource = res
		s.provider = sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(s.processor), sdklog.WithAttributeCountLimit(-1))
	}
	provider := s.provider
	s.mu.Unlock()
	return provider.Logger(scope, log.WithInstrumentationVersion(span.Version), log.WithSchemaURL(span.ScopeSchema), log.WithInstrumentationAttributes(attributes(span.ScopeAttributes)...))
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

func (s *stream) emit(ctx context.Context, r mtel.Record) error {
	var record log.Record
	record.SetTimestamp(r.Time)
	record.SetObservedTimestamp(time.Now())
	record.SetEventName(r.Name)
	span, isSpan := ctx.Value(bridge.SpanKey{}).(bridge.Span)
	body := map[string]any(r.Body)
	if !isSpan && len(body) > 0 {
		data, err := json.Marshal(r.Body)
		if err != nil {
			return err
		}
		d := json.NewDecoder(bytes.NewReader(data))
		d.UseNumber()
		body = nil
		if err := d.Decode(&body); err != nil {
			return err
		}
	}
	attrs := map[string]any{
		"mtel.body":    body,
		"mtel.source":  r.Source,
		"mtel.context": r.Context,
	}
	if file, line := codeLocation(r.Source["location"]); line > 0 {
		attrs["code.file.path"] = file
		attrs["code.line.number"] = line
		if fn, ok := ctx.Value(bridge.FunctionKey{}).(string); ok {
			attrs["code.function.name"] = fn
		}
	}
	source := make(map[string]any)
	for key, canonical := range aliases {
		text := r.Source[canonical]
		if text == "" {
			text = r.Source[key]
			if key == "env" && text == "prod" {
				text = "production"
			}
		}
		if text == "" {
			continue
		}
		if key == "process_id" {
			if pid, err := strconv.ParseUint(text, 10, 63); err == nil && pid > 0 {
				source[canonical] = int64(pid)
			}
			continue
		}
		source[canonical] = text
	}
	scope := "monotelemetry"
	native, captured := ctx.Value(bridge.LogKey{}).(bridge.Log)
	if captured || r.Name == "log" {
		level, hasLevel := body[slog.LevelKey].(string)
		msg, hasMsg := body[slog.MessageKey].(string)
		n := severity(level)
		if captured || (hasLevel && hasMsg && n != log.SeverityUndefined) {
			if hasLevel {
				record.SetSeverity(n)
				record.SetSeverityText(level)
			}
			if hasMsg {
				record.SetBody(attribute.StringValue(msg))
			}
		}
		if name, ok := body["logger"].(string); native.Named && ok {
			scope = name
		}
		if len(native.ErrorPath) > 0 {
			var message any = body
			for _, key := range native.ErrorPath {
				fields, _ := message.(map[string]any)
				message = fields[key]
			}
			if msg, ok := message.(string); ok {
				attrs["exception.message"] = msg
				if native.TypeKey == "" {
					attrs["exception.type"] = native.ErrorType
				} else if kind, ok := body[native.TypeKey].(string); ok {
					attrs["exception.type"] = kind
				}
				if stack, ok := body["stacktrace"].(string); native.Stack && ok {
					attrs["exception.stacktrace"] = stack
				}
			}
		}
	}
	if isSpan {
		scope = span.Scope
		for k, v := range span.Resource {
			if k == "service.name" && source[k] != nil {
				if name, ok := v.(string); ok && strings.HasPrefix(name, "unknown_service:") {
					continue
				}
			}
			source[k] = v
		}
		original := body
		if !span.Event {
			original, _ = body["attributes"].(map[string]any)
		}
		for k, v := range original {
			if _, exists := attrs[k]; !exists {
				attrs[k] = v
			}
		}
		if span.DroppedAttributes > 0 {
			attrs["mtel.dropped_attributes_count"] = span.DroppedAttributes
		}
	}
	record.AddAttributes(attributes(attrs)...)
	res := resource.NewWithAttributes(span.ResourceSchema, attributes(source)...)
	logger := s.logger(res, scope, span)
	if !trace.SpanContextFromContext(ctx).IsValid() {
		ctx = trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	}
	var err error
	logger.Emit(context.WithValue(ctx, resultKey{}, &err), record)
	return err
}

func attributes[T any](m map[string]T) []attribute.KeyValue {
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
		return attribute.MapValue(attributes(x)...)
	case map[string]string:
		return attribute.MapValue(attributes(x)...)
	case map[string]any:
		return attribute.MapValue(attributes(x)...)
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

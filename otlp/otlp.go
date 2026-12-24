package otlp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
	"go.opentelemetry.io/otel/trace"
	collector "go.opentelemetry.io/proto/slim/otlp/collector/logs/v1"
	common "go.opentelemetry.io/proto/slim/otlp/common/v1"
	logs "go.opentelemetry.io/proto/slim/otlp/logs/v1"
	resource "go.opentelemetry.io/proto/slim/otlp/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type sender func(context.Context, *collector.ExportLogsServiceRequest, *collector.ExportLogsServiceResponse) error

type httpConfig struct {
	headers   http.Header
	transport http.RoundTripper
}

type HTTPOption func(*httpConfig)

func WithHeaders(headers http.Header) HTTPOption {
	return func(cfg *httpConfig) { cfg.headers = headers.Clone() }
}

func WithTransport(transport http.RoundTripper) HTTPOption {
	return func(cfg *httpConfig) { cfg.transport = transport }
}

func HTTP(endpoint string, options ...HTTPOption) (mtel.Sink, error) {
	send, err := httpSender(endpoint, options...)
	if err != nil {
		return nil, err
	}
	return send.emit, nil
}

func httpSender(endpoint string, options ...HTTPOption) (sender, error) {
	target, err := url.Parse(endpoint)
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" {
		return nil, errors.New("otlp: expected an HTTP or HTTPS endpoint")
	}
	if !strings.HasSuffix(strings.TrimRight(target.Path, "/"), "/v1/logs") {
		target = target.JoinPath("v1/logs")
	}
	var cfg httpConfig
	for _, option := range options {
		option(&cfg)
	}
	client := &http.Client{
		Transport:     cfg.transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return func(ctx context.Context, request *collector.ExportLogsServiceRequest, ack *collector.ExportLogsServiceResponse) error {
		data, err := proto.Marshal(request)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(data))
		if err != nil {
			return err
		}
		if cfg.headers != nil {
			req.Header = cfg.headers.Clone()
		}
		req.Header.Set("Content-Type", "application/x-protobuf")
		res, err := client.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return fmt.Errorf("otlp: %s", res.Status)
		}
		response, err := io.ReadAll(io.LimitReader(res.Body, 64<<10))
		if err != nil {
			return err
		}
		return proto.Unmarshal(response, ack)
	}, nil
}

func GRPC(conn grpc.ClientConnInterface) mtel.Sink {
	return grpcSender(conn).emit
}

func grpcSender(conn grpc.ClientConnInterface) sender {
	return func(ctx context.Context, request *collector.ExportLogsServiceRequest, ack *collector.ExportLogsServiceResponse) error {
		return conn.Invoke(ctx, "/opentelemetry.proto.collector.logs.v1.LogsService/Export", request, ack, grpc.StaticMethod())
	}
}

func (s sender) emit(ctx context.Context, r mtel.Record) error {
	msg, err := encode(ctx, r)
	if err != nil {
		return err
	}
	return s.export(ctx, []*logs.ResourceLogs{msg})
}

func (s sender) export(ctx context.Context, records []*logs.ResourceLogs) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	target, cancel := context.WithTimeout(context.WithValue(context.Background(), bridge.Suppress{}, true), 5*time.Second)
	defer cancel()
	stop := context.AfterFunc(ctx, cancel)
	defer stop()
	var ack collector.ExportLogsServiceResponse
	if err := s(target, &collector.ExportLogsServiceRequest{ResourceLogs: records}, &ack); err != nil {
		return err
	}
	if ps := ack.PartialSuccess; ps.GetRejectedLogRecords() > 0 {
		return fmt.Errorf("otlp: %d rejected log records: %s", ps.RejectedLogRecords, ps.ErrorMessage)
	}
	return nil
}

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

func encode(ctx context.Context, r mtel.Record) (*logs.ResourceLogs, error) {
	observed := time.Now()
	span, isSpan := ctx.Value(bridge.SpanKey{}).(bridge.Span)
	body := map[string]any(r.Body)
	if !isSpan && len(body) > 0 {
		data, err := json.Marshal(r.Body)
		if err != nil {
			return nil, err
		}
		d := json.NewDecoder(bytes.NewReader(data))
		d.UseNumber()
		body = nil
		if err := d.Decode(&body); err != nil {
			return nil, err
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
	scope := &common.InstrumentationScope{Name: "monotelemetry"}
	log := &logs.LogRecord{TimeUnixNano: uint64(r.Time.UnixNano()), ObservedTimeUnixNano: uint64(observed.UnixNano()), EventName: r.Name}
	if native, ok := ctx.Value(bridge.LogKey{}).(bridge.Log); ok {
		if level, ok := body[slog.LevelKey].(string); ok {
			log.SeverityNumber = logs.SeverityNumber(native.Severity)
			log.SeverityText = level
		}
		if msg, ok := body[slog.MessageKey].(string); ok {
			log.Body = value(msg)
		}
		if name, ok := body["logger"].(string); native.Named && ok {
			scope.Name = name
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
		scope.Name = span.Scope
		scope.Version = span.Version
		scope.Attributes = attributes(span.ScopeAttributes)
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
		log.DroppedAttributesCount = uint32(span.DroppedAttributes)
	}
	log.Attributes = attributes(attrs)
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		traceID, spanID := sc.TraceID(), sc.SpanID()
		log.TraceId = traceID[:]
		log.SpanId = spanID[:]
		log.Flags = uint32(sc.TraceFlags())
	}
	return &logs.ResourceLogs{
		Resource:  &resource.Resource{Attributes: attributes(source)},
		SchemaUrl: span.ResourceSchema,
		ScopeLogs: []*logs.ScopeLogs{{Scope: scope, SchemaUrl: span.ScopeSchema, LogRecords: []*logs.LogRecord{log}}},
	}, nil
}

func attributes[T any](m map[string]T) []*common.KeyValue {
	out := make([]*common.KeyValue, 0, len(m))
	for k, v := range m {
		out = append(out, &common.KeyValue{Key: k, Value: value(v)})
	}
	return out
}

func value(v any) *common.AnyValue {
	var out common.AnyValue
	switch x := v.(type) {
	case string:
		out.Value = &common.AnyValue_StringValue{StringValue: x}
	case bool:
		out.Value = &common.AnyValue_BoolValue{BoolValue: x}
	case int:
		out.Value = &common.AnyValue_IntValue{IntValue: int64(x)}
	case float64:
		out.Value = &common.AnyValue_DoubleValue{DoubleValue: x}
	case []byte:
		out.Value = &common.AnyValue_BytesValue{BytesValue: x}
	case int64:
		out.Value = &common.AnyValue_IntValue{IntValue: x}
	case json.Number:
		if n, err := x.Int64(); err == nil {
			out.Value = &common.AnyValue_IntValue{IntValue: n}
		} else if f, err := x.Float64(); err == nil && strings.ContainsAny(string(x), ".eE") {
			out.Value = &common.AnyValue_DoubleValue{DoubleValue: f}
		} else {
			out.Value = &common.AnyValue_StringValue{StringValue: x.String()}
		}
	case mtel.Fields:
		out.Value = &common.AnyValue_KvlistValue{KvlistValue: &common.KeyValueList{Values: attributes(x)}}
	case map[string]string:
		out.Value = &common.AnyValue_KvlistValue{KvlistValue: &common.KeyValueList{Values: attributes(x)}}
	case map[string]any:
		out.Value = &common.AnyValue_KvlistValue{KvlistValue: &common.KeyValueList{Values: attributes(x)}}
	default:
		if list := reflect.ValueOf(v); list.Kind() == reflect.Slice {
			a := make([]*common.AnyValue, list.Len())
			for i := range a {
				a[i] = value(list.Index(i).Interface())
			}
			out.Value = &common.AnyValue_ArrayValue{ArrayValue: &common.ArrayValue{Values: a}}
		}
	}
	return &out
}

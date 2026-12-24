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

func HTTP(endpoint string) (mtel.Sink, error) {
	send, err := httpSender(endpoint)
	if err != nil {
		return nil, err
	}
	return send.emit, nil
}

func httpSender(endpoint string) (sender, error) {
	target, err := url.Parse(endpoint)
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" {
		return nil, errors.New("otlp: expected an HTTP or HTTPS endpoint")
	}
	if !strings.HasSuffix(target.Path, "/v1/logs") {
		target = target.JoinPath("v1/logs")
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return func(ctx context.Context, request *collector.ExportLogsServiceRequest, ack *collector.ExportLogsServiceResponse) error {
		data, err := proto.Marshal(request)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(data))
		if err != nil {
			return err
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
	"region": "cloud.region", "env": "deployment.environment.name",
}

func encode(ctx context.Context, r mtel.Record) (*logs.ResourceLogs, error) {
	var body map[string]any
	if len(r.Body) > 0 {
		data, err := json.Marshal(r.Body)
		if err != nil {
			return nil, err
		}
		d := json.NewDecoder(bytes.NewReader(data))
		d.UseNumber()
		if err := d.Decode(&body); err != nil {
			return nil, err
		}
	}
	attrs := map[string]any{
		"mtel.body":    body,
		"mtel.source":  r.Source,
		"mtel.context": r.Context,
	}
	if file := r.Source["location"]; file != "" {
		if i := strings.LastIndexByte(file, ':'); i >= 0 {
			if line, err := strconv.ParseUint(file[i+1:], 10, 32); err == nil {
				attrs["code.line.number"] = int64(line)
				file = file[:i]
			}
		}
		attrs["code.file.path"] = file
	}
	source := make(map[string]string)
	for key, canonical := range aliases {
		if v, ok := r.Source[canonical]; ok {
			source[canonical] = v
		} else if v, ok := r.Source[key]; ok {
			source[canonical] = v
		}
	}
	log := &logs.LogRecord{TimeUnixNano: uint64(r.Time.UnixNano()), EventName: r.Name, Attributes: attributes(attrs)}
	if severity, ok := ctx.Value(bridge.LogSeverityKey{}).(int); ok {
		if level, ok := body[slog.LevelKey].(string); ok {
			log.SeverityNumber = logs.SeverityNumber(severity)
			log.SeverityText = level
		}
		if msg, ok := body[slog.MessageKey].(string); ok {
			log.Body = value(msg)
		}
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		traceID, spanID := sc.TraceID(), sc.SpanID()
		log.TraceId = traceID[:]
		log.SpanId = spanID[:]
		log.Flags = uint32(sc.TraceFlags())
	}
	return &logs.ResourceLogs{
		Resource:  &resource.Resource{Attributes: attributes(source)},
		ScopeLogs: []*logs.ScopeLogs{{Scope: &common.InstrumentationScope{Name: "monotelemetry"}, LogRecords: []*logs.LogRecord{log}}},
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
	case []any:
		a := make([]*common.AnyValue, len(x))
		for i, item := range x {
			a[i] = value(item)
		}
		out.Value = &common.AnyValue_ArrayValue{ArrayValue: &common.ArrayValue{Values: a}}
	case map[string]string:
		out.Value = &common.AnyValue_KvlistValue{KvlistValue: &common.KeyValueList{Values: attributes(x)}}
	case map[string]any:
		out.Value = &common.AnyValue_KvlistValue{KvlistValue: &common.KeyValueList{Values: attributes(x)}}
	}
	return &out
}

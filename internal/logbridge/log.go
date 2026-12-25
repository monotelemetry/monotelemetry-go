package logbridge

import (
	"context"
	"log/slog"
	"reflect"
	"slices"
	"time"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
	_ "github.com/monotelemetry/monotelemetry-go/opentelemetry/tracecontext"
	"go.opentelemetry.io/otel/trace"
)

type Fields struct {
	Logger     string
	Stacktrace string
	errorPath  []string
	errorType  string
}

func (f *Fields) Field(path []string, key string, err error) bool {
	if err != nil {
		v := reflect.ValueOf(err)
		if v.Kind() != reflect.Pointer || !v.IsNil() {
			f.errorType = v.Type().String()
			f.errorPath = append(slices.Clip(path), key)
			return true
		}
	}
	if len(f.errorPath) > len(path) && f.errorPath[len(path)] == key && slices.Equal(f.errorPath[:len(path)], path) {
		f.errorType = ""
		f.errorPath = nil
	}
	return false
}

func (f Fields) Emit(ctx context.Context, emitter *mtel.Emitter, at time.Time, pc uintptr, level, message string, body mtel.Fields) error {
	if emitter == nil {
		emitter = mtel.EmitterFromContext(ctx)
	}
	var name string
	for _, key := range []string{"event_name", "event.name"} {
		if len(f.errorPath) > 0 && f.errorPath[0] == key {
			continue
		}
		value, _ := body[key].(string)
		if value != "" && (name == "" || name == value) {
			name = value
			delete(body, key)
		}
	}
	if name == "" {
		name = "log"
	}
	var extra mtel.Fields
	set := func(key, value string) {
		if original, exists := body[key]; exists {
			if extra == nil {
				extra = mtel.Fields{}
			}
			extra[key] = original
		}
		body[key] = value
	}
	set(slog.LevelKey, level)
	set(slog.MessageKey, message)
	if f.errorType != "" {
		set("error_type", f.errorType)
	}
	if f.Logger != "" {
		set("logger", f.Logger)
	}
	if f.Stacktrace != "" {
		set("stacktrace", f.Stacktrace)
	}
	if extra != nil {
		if previous, ok := body["extra"]; ok {
			extra["extra"] = previous
		}
		body["extra"] = extra
		if len(f.errorPath) > 0 {
			if _, moved := extra[f.errorPath[0]]; moved {
				f.errorPath = append([]string{"extra"}, f.errorPath...)
			}
		}
	}
	ctx = context.WithValue(ctx, bridge.LogKey{}, bridge.Log{
		Named:     f.Logger != "",
		Stack:     f.Stacktrace != "",
		ErrorPath: f.errorPath,
	})
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		if _, ok := mtel.Get(ctx, "trace_id"); !ok {
			ctx = mtel.With(ctx, "trace_id", sc.TraceID().String())
		}
		if _, ok := mtel.Get(ctx, "span_id"); !ok {
			ctx = mtel.With(ctx, "span_id", sc.SpanID().String())
		}
	}
	ctx, source := bridge.Caller(ctx, pc)
	return emitter.Capture(context.WithoutCancel(ctx), mtel.Record{Time: at, Name: name, Body: body, Source: source})
}

package logbridge

import (
	"context"
	"log/slog"
	"reflect"
	"slices"
	"time"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
	"go.opentelemetry.io/otel/trace"
)

type Fields bridge.Log

func (f *Fields) Field(path []string, key string, err error) bool {
	if len(path) == 0 && (key == slog.LevelKey || key == slog.MessageKey) {
		return false
	}
	if err != nil {
		v := reflect.ValueOf(err)
		if v.Kind() != reflect.Pointer || !v.IsNil() {
			f.ErrorType = v.Type().String()
			f.ErrorPath = append(slices.Clip(path), key)
			return true
		}
	}
	if len(f.ErrorPath) > len(path) && f.ErrorPath[len(path)] == key && slices.Equal(f.ErrorPath[:len(path)], path) {
		f.ErrorType = ""
		f.ErrorPath = nil
	}
	return false
}

func (f Fields) Emit(ctx context.Context, emitter *mtel.Emitter, at time.Time, pc uintptr, level, message string, body mtel.Fields) error {
	if emitter == nil {
		emitter = mtel.EmitterFromContext(ctx)
	}
	name, _ := body["event.name"].(string)
	if name == "" {
		name = "log"
	}
	body[slog.LevelKey] = level
	body[slog.MessageKey] = message
	if f.ErrorType != "" {
		for _, key := range []string{"error_type", "exception_type"} {
			if _, exists := body[key]; !exists {
				body[key] = f.ErrorType
				f.TypeKey = key
				break
			}
		}
	}
	ctx = context.WithValue(ctx, bridge.LogKey{}, bridge.Log(f))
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

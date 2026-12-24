package logbridge

import (
	"context"
	"log/slog"
	"time"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
	"go.opentelemetry.io/otel/trace"
)

func Emit(ctx context.Context, emitter *mtel.Emitter, at time.Time, pc uintptr, severity int, level, message string, body mtel.Fields) error {
	name, _ := body["event.name"].(string)
	if name == "" {
		name = "log.record"
	}
	body[slog.LevelKey] = level
	body[slog.MessageKey] = message
	ctx = context.WithValue(ctx, bridge.LogSeverityKey{}, severity)
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		if _, ok := mtel.Get(ctx, "trace_id"); !ok {
			ctx = mtel.With(ctx, "trace_id", sc.TraceID().String())
		}
		if _, ok := mtel.Get(ctx, "span_id"); !ok {
			ctx = mtel.With(ctx, "span_id", sc.SpanID().String())
		}
	}
	return emitter.Capture(ctx, mtel.Record{Time: at, Name: name, Body: body, Source: bridge.Caller(pc)})
}

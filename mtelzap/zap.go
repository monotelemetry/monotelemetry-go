package mtelzap

import (
	"context"
	"slices"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/logbridge"
	"go.uber.org/zap/zapcore"
)

type core struct {
	ctx     context.Context
	emitter *mtel.Emitter
	bound   []zapcore.Field
}

func New(ctx context.Context, e *mtel.Emitter) zapcore.Core {
	return core{ctx: ctx, emitter: e}
}

func (c core) With(fields []zapcore.Field) zapcore.Core {
	c.bound = append(slices.Clip(c.bound), fields...)
	return c
}

func (core) Enabled(zapcore.Level) bool { return true }
func (c core) Check(e zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	return ce.AddCore(e, c)
}

func (c core) Write(e zapcore.Entry, fields []zapcore.Field) error {
	enc := zapcore.NewMapObjectEncoder()
	for _, f := range c.bound {
		f.AddTo(enc)
	}
	for _, f := range fields {
		f.AddTo(enc)
	}
	if e.LoggerName != "" {
		enc.Fields["logger"] = e.LoggerName
	}
	return logbridge.Emit(c.ctx, c.emitter, e.Time, e.Caller.PC, e.Level.String(), e.Message, enc.Fields)
}

func (core) Sync() error { return nil }

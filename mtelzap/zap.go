package mtelzap

import (
	"context"
	"slices"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/logbridge"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type core struct {
	ctx     context.Context
	emitter *mtel.Emitter
	filter  zapcore.LevelEnabler
	bound   []zapcore.Field
}

type requestContext struct{ context.Context }

func Context(ctx context.Context) zapcore.Field {
	return zapcore.Field{Type: zapcore.SkipType, Interface: requestContext{ctx}}
}

func New(ctx context.Context, e *mtel.Emitter) zapcore.Core {
	return core{ctx: ctx, emitter: e}
}

func Wrap(ctx context.Context, e *mtel.Emitter) zap.Option {
	return zap.WrapCore(func(base zapcore.Core) zapcore.Core {
		return zapcore.NewTee(base, core{ctx: ctx, emitter: e, filter: base})
	})
}

func (c core) With(fields []zapcore.Field) zapcore.Core {
	c.bound = append(slices.Clip(c.bound), fields...)
	return c
}

func (c core) Enabled(level zapcore.Level) bool {
	return c.filter == nil || c.filter.Enabled(level)
}

func (c core) Check(e zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if !c.Enabled(e.Level) {
		return ce
	}
	return ce.AddCore(e, c)
}

func (c core) Write(e zapcore.Entry, fields []zapcore.Field) error {
	ctx := c.ctx
	enc := zapcore.NewMapObjectEncoder()
	var native logbridge.Fields
	var path []string
	for _, fields := range [][]zapcore.Field{c.bound, fields} {
		for _, f := range fields {
			if f.Type == zapcore.SkipType {
				if request, ok := f.Interface.(requestContext); ok {
					ctx = request.Context
				}
				continue
			}
			f.AddTo(enc)
			var err error
			if f.Type == zapcore.ErrorType {
				err, _ = f.Interface.(error)
			}
			native.Field(path, f.Key, err)
			if f.Type == zapcore.NamespaceType {
				path = append(path, f.Key)
			}
		}
	}
	if _, exists := enc.Fields["logger"]; !exists && e.LoggerName != "" {
		native.Named = true
		enc.Fields["logger"] = e.LoggerName
	}
	if _, exists := enc.Fields["stacktrace"]; !exists && e.Stack != "" {
		native.Stack = true
		enc.Fields["stacktrace"] = e.Stack
	}
	return native.Emit(ctx, c.emitter, e.Time, e.Caller.PC, e.Level.String(), e.Message, enc.Fields)
}

func (core) Sync() error { return nil }

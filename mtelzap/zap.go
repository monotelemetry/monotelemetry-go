// Package mtelzap captures zap entries as events.
package mtelzap

import (
	"context"
	"slices"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/internal/logbridge"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type core struct {
	emitter *mtel.Emitter
	filter  zapcore.LevelEnabler
	bound   []zapcore.Field
}

type requestContext struct{ context.Context }

// Context attaches ctx to a log entry or a logger derived with With.
// An entry context takes precedence over the logger context.
func Context(ctx context.Context) zapcore.Field {
	return zapcore.Field{Type: zapcore.SkipType, Interface: requestContext{ctx}}
}

// New sends entries to e. With a nil emitter, the core uses the emitter in the
// attached Context or falls back to the process default.
func New(e *mtel.Emitter) zapcore.Core {
	return core{emitter: e}
}

// Wrap adds capture to a logger and respects its existing level filter.
// A nil emitter selects the attached context’s emitter or the process default.
func Wrap(e *mtel.Emitter) zap.Option {
	return zap.WrapCore(func(base zapcore.Core) zapcore.Core {
		return zapcore.NewTee(base, core{emitter: e, filter: base})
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
	ctx := context.Background()
	enc := zapcore.NewMapObjectEncoder()
	native := logbridge.Fields{Logger: e.LoggerName, Stacktrace: e.Stack}
	var path []string
	for _, fields := range [][]zapcore.Field{c.bound, fields} {
		for _, f := range fields {
			if f.Type == zapcore.SkipType {
				if request, ok := f.Interface.(requestContext); ok && request.Context != nil {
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
	normalize(enc.Fields, path)
	native.Emit(ctx, c.emitter, e.Time, e.Caller.PC, e.Level.CapitalString(), e.Message, enc.Fields)
	return nil
}

func normalize(fields map[string]any, namespace []string) {
	for key, value := range fields {
		if len(namespace) > 0 && key == namespace[0] {
			if nested, ok := value.(map[string]any); ok {
				normalize(nested, namespace[1:])
				continue
			}
		}
		fields[key] = logbridge.JSONValue(value)
	}
}

func (core) Sync() error { return nil }

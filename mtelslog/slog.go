// Package mtelslog captures log/slog entries as events.
package mtelslog

import (
	"context"
	"log/slog"
	"slices"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/internal/bridge"
	"go.monotelemetry.io/mtel/internal/logbridge"
)

type attributes struct {
	path  []string
	attrs []slog.Attr
}

type handler struct {
	emitter *mtel.Emitter
	filter  func(context.Context, slog.Level) bool
	path    []string
	bound   []attributes
}

// New returns a handler that sends log entries to e. A nil emitter selects the emitter in the log context or the process default.
func New(e *mtel.Emitter) slog.Handler { return handler{emitter: e} }

// Wrap keeps h and also captures entries enabled by h. A nil emitter uses the log context’s emitter or the process default.
func Wrap(h slog.Handler, e *mtel.Emitter) slog.Handler {
	return slog.NewMultiHandler(h, handler{emitter: e, filter: h.Enabled})
}

func (h handler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.filter == nil || h.filter(ctx, level)
}

func (h handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.bound = append(slices.Clip(h.bound), attributes{h.path, attrs})
	return h
}

func (h handler) WithGroup(name string) slog.Handler {
	if name != "" {
		h.path = append(slices.Clip(h.path), name)
	}
	return h
}

func (h handler) Handle(ctx context.Context, r slog.Record) error {
	body := mtel.Fields{}
	var fields logbridge.Fields
	for _, group := range h.bound {
		for _, attr := range group.attrs {
			put(body, group.path, attr, &fields)
		}
	}
	r.Attrs(func(a slog.Attr) bool { put(body, h.path, a, &fields); return true })
	fields.Emit(ctx, h.emitter, r.Time, r.PC, r.Level.String(), r.Message, body)
	return nil
}

func put(body mtel.Fields, path []string, a slog.Attr, fields *logbridge.Fields) {
	v := a.Value.Resolve()
	if v.Kind() == slog.KindGroup {
		if a.Key != "" {
			path = append(slices.Clip(path), a.Key)
		}
		for _, child := range v.Group() {
			put(body, path, child, fields)
		}
		return
	}
	if a.Key == "" && v.Equal(slog.Value{}) {
		return
	}
	for _, name := range path {
		group, ok := body[name].(mtel.Fields)
		if !ok {
			group = mtel.Fields{}
			body[name] = group
		}
		body = group
	}
	err, _ := v.Any().(error)
	if fields.Field(path, a.Key, err) {
		body[a.Key] = bridge.ErrorText(err)
		return
	}
	value := v.Any()
	if v.Kind() == slog.KindFloat64 || v.Kind() == slog.KindAny {
		value = logbridge.JSONValue(value)
	}
	body[a.Key] = value
}

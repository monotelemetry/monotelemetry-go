package mtelslog

import (
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"slices"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/logbridge"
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

func New(e *mtel.Emitter) slog.Handler { return handler{emitter: e} }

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
		body[a.Key] = err.Error()
		return
	}
	value := v.Any()
	switch v.Kind() {
	case slog.KindFloat64:
		if n := v.Float64(); math.IsNaN(n) || math.IsInf(n, 0) {
			value = "!ERROR:json: unsupported value: " + v.String()
		}
	case slog.KindAny:
		data, err := json.Marshal(value)
		if err != nil {
			value = "!ERROR:" + err.Error()
		} else {
			value = json.RawMessage(data)
		}
	}
	body[a.Key] = value
}

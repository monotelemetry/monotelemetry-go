package mtel

import (
	"context"
	"maps"
	"reflect"
	"slices"

	"go.monotelemetry.io/mtel/internal/bridge"
	"go.monotelemetry.io/mtel/propagation"
)

// Sink receives records from an emitter. An optional Enabled(string) bool checks names
// before building records. Optional Flush and Shutdown methods take context.Context
// and return either nothing or an error. The emitter reports delivery errors to standard error.
//
// Use MapSink or a filter to customize an existing destination. Each emitter calls
// Shutdown on its custom sinks, even when another emitter uses the same instance.
// For a shared custom writer, implement Flush and let the caller close the writer
// after all emitters stop. Built-in database sinks track their emitters automatically.
type Sink interface {
	// Emit delivers one record. Treat the fields as read-only and copy any data retained after the call.
	Emit(context.Context, Record)
}

// SinkFunc adapts a function to the Sink interface.
type SinkFunc func(context.Context, Record)

// Enabled reports whether the function is non-nil for any event name.
func (s SinkFunc) Enabled(string) bool { return s != nil }

// Emit calls the underlying function with ctx and r.
func (s SinkFunc) Emit(ctx context.Context, r Record) {
	s(ctx, r)
}

type multiSink []Sink

// MultiSink sends a separate copy of each record to each selected destination in order.
func MultiSink(sinks ...Sink) Sink {
	return multiSink(slices.Clone(sinks))
}

func selectSink(sink Sink, name string) Sink {
	switch s := sink.(type) {
	case nameFilter:
		if !s.accepts(name) {
			return nil
		}
		return selectSink(s.Sink, name)
	case eventFilter:
		if next := selectSink(s.Sink, name); next != nil {
			return eventFilter{next, s.accepts}
		}
	case multiSink:
		var selected multiSink
		for _, child := range s {
			if next := selectSink(child, name); next != nil {
				selected = append(selected, next)
			}
		}
		if len(selected) != 0 {
			return SinkFunc(selected.emit)
		}
	default:
		if gate, ok := s.(interface{ Enabled(string) bool }); ok && !gate.Enabled(name) {
			return nil
		}
		return s
	}
	return nil
}

func (s multiSink) Emit(ctx context.Context, r Record) {
	if target := selectSink(s, r.Name); target != nil {
		target.Emit(ctx, r)
	}
}

func (s multiSink) emit(ctx context.Context, r Record) {
	for _, next := range s {
		branch := r
		branch.Source = cloneFields(r.Source)
		branch.Body = cloneFields(r.Body)
		branch.Context = maps.Clone(r.Context)
		next.Emit(ctx, branch)
	}
}

type containerID struct {
	kind   reflect.Type
	ptr    uintptr
	length int
}

func cloneFields(fields Fields) Fields {
	out := maps.Clone(fields)
	for key, value := range fields {
		v := reflect.ValueOf(value)
		switch v.Kind() {
		case reflect.Map, reflect.Slice, reflect.Array:
			out[key] = cloneValue(v, make(map[containerID]reflect.Value)).Interface()
		}
	}
	return out
}

func cloneValue(v reflect.Value, copies map[containerID]reflect.Value) reflect.Value {
	if v.Kind() == reflect.Interface && !v.IsNil() {
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Map, reflect.Slice:
		if v.IsNil() {
			return v
		}
		id := containerID{v.Type(), v.Pointer(), v.Len()}
		if existing, ok := copies[id]; ok {
			return existing
		}
		if v.Kind() == reflect.Map {
			out := reflect.MakeMapWithSize(v.Type(), v.Len())
			copies[id] = out
			for it := v.MapRange(); it.Next(); {
				out.SetMapIndex(it.Key(), cloneValue(it.Value(), copies))
			}
			return out
		}
		out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		copies[id] = out
		switch v.Type().Elem().Kind() {
		case reflect.Map, reflect.Slice, reflect.Array, reflect.Interface:
			for i := range v.Len() {
				out.Index(i).Set(cloneValue(v.Index(i), copies))
			}
		default:
			reflect.Copy(out, v)
		}
		return out
	case reflect.Array:
		out := reflect.New(v.Type()).Elem()
		for i := range v.Len() {
			out.Index(i).Set(cloneValue(v.Index(i), copies))
		}
		return out
	default:
		return v
	}
}

// TraceIDSink adds the forwarded W3C trace ID when both trace_id and span_id are absent from the record context.
func TraceIDSink(next Sink) Sink {
	return MapSink(next, func(ctx context.Context, r Record) Record {
		_, hasTrace := r.Context["trace_id"]
		_, hasSpan := r.Context["span_id"]
		if hasTrace || hasSpan {
			return r
		}
		parent, _ := propagation.InjectTrace(ctx)
		if parent != "" {
			fields := make(map[string]string, len(r.Context)+1)
			maps.Copy(fields, r.Context)
			fields["trace_id"] = parent[3:35]
			r.Context = fields
		}
		return r
	})
}

type mapSink struct {
	Sink
	transform func(context.Context, Record) Record
}

// MapSink transforms each record before the next sink filters or delivers it.
func MapSink(next Sink, transform func(context.Context, Record) Record) Sink {
	return mapSink{next, transform}
}

func (s mapSink) Emit(ctx context.Context, r Record) {
	r = s.transform(ctx, r)
	if target := selectSink(s.Sink, r.Name); target != nil {
		target.Emit(ctx, r)
	}
}

type nameFilter struct {
	Sink
	accepts func(string) bool
}

// FilterByName filters on the event name before the emitter constructs a record.
func FilterByName(next Sink, accepts func(string) bool) Sink {
	return nameFilter{next, accepts}
}

func (s nameFilter) Emit(ctx context.Context, r Record) {
	if !s.accepts(r.Name) {
		return
	}
	s.Sink.Emit(ctx, r)
}

type eventFilter struct {
	Sink
	accepts func(Record) bool
}

// FilterByEvent tests the complete record before forwarding it to next.
func FilterByEvent(next Sink, accepts func(Record) bool) Sink {
	return eventFilter{next, accepts}
}

func (s eventFilter) Emit(ctx context.Context, r Record) {
	if !s.accepts(r) {
		return
	}
	s.Sink.Emit(ctx, r)
}

// Flush asks sinks to finish pending deliveries while keeping them available for new events.
// It returns ctx.Err() if the context ends before the call returns.
func (e *Emitter) Flush(ctx context.Context) error {
	return e.finish(ctx, false)
}

// Shutdown stops this emitter and drains its sinks. The last emitter using a database sink stops the writer. Call it before closing downstream clients.
// If the call returns ctx.Err(), wait again with a fresh context before closing the client.
func (e *Emitter) Shutdown(ctx context.Context) error {
	return e.finish(ctx, true)
}

func (e *Emitter) finish(ctx context.Context, shutdown bool) error {
	if e == nil || e.sink == nil {
		return nil
	}
	ctx = context.WithValue(ctx, bridge.Suppress{}, true)
	first := shutdown && !e.closed.Swap(true)
	eachSink(e.sink, func(s Sink) {
		stop := shutdown
		if shutdown {
			if owners := bridge.OwnersOf(s); owners != nil {
				if first {
					stop = owners.Add(-1) == 0
				} else {
					stop = owners.Load() == 0
				}
			}
		}
		if stop {
			switch closer := s.(type) {
			case interface{ Shutdown(context.Context) }:
				closer.Shutdown(ctx)
				return
			case interface{ Shutdown(context.Context) error }:
				if err := closer.Shutdown(ctx); err != nil && err != ctx.Err() {
					bridge.Warn("sink shutdown failed")
				}
				return
			}
		}
		switch flusher := s.(type) {
		case interface{ Flush(context.Context) }:
			flusher.Flush(ctx)
		case interface{ Flush(context.Context) error }:
			if err := flusher.Flush(ctx); err != nil && err != ctx.Err() {
				bridge.Warn("sink flush failed")
			}
		}
	})
	return ctx.Err()
}

func eachSink(root Sink, f func(Sink)) {
	seen := make(map[Sink]bool)
	var visit func(Sink)
	visit = func(s Sink) {
		switch sink := s.(type) {
		case multiSink:
			for _, child := range sink {
				visit(child)
			}
			return
		case nameFilter:
			visit(sink.Sink)
			return
		case eventFilter:
			visit(sink.Sink)
			return
		case mapSink:
			visit(sink.Sink)
			return
		}
		if v := reflect.ValueOf(s); v.Kind() == reflect.Pointer {
			if v.IsNil() || seen[s] {
				return
			}
			seen[s] = true
		}
		f(s)
	}
	visit(root)
}

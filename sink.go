package mtel

import (
	"context"
	"maps"
	"reflect"
	"slices"

	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
	"github.com/monotelemetry/monotelemetry-go/propagation"
)

type Sink interface {
	Emit(context.Context, Record)
}

type SinkFunc func(context.Context, Record)

func (s SinkFunc) Enabled(string) bool { return s != nil }

func (s SinkFunc) Emit(ctx context.Context, r Record) {
	s(ctx, r)
}

type multiSink []Sink

func MultiSink(sinks ...Sink) Sink {
	return multiSink(slices.Clone(sinks))
}

func selectSink(sink Sink, name string) Sink {
	defer isolate("sink failed to filter an event")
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
		deliver(ctx, next, branch)
	}
}

func deliver(ctx context.Context, sink Sink, record Record) {
	defer isolate("sink failed to emit an event")
	sink.Emit(ctx, record)
}

func isolate(message string) {
	if recover() != nil {
		bridge.Warn(message)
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

func TraceIDSink(next Sink) Sink {
	return MapSink(next, func(ctx context.Context, r Record) Record {
		if id := propagation.TraceID(ctx); id != "" {
			r.AddContext("trace_id", id)
		}
		return r
	})
}

type mapSink struct {
	Sink
	transform func(context.Context, Record) Record
}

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

func FilterByEvent(next Sink, accepts func(Record) bool) Sink {
	return eventFilter{next, accepts}
}

func (s eventFilter) Emit(ctx context.Context, r Record) {
	if !s.accepts(r) {
		return
	}
	s.Sink.Emit(ctx, r)
}

func (e *Emitter) Flush(ctx context.Context) {
	e.finish(ctx, false)
}

func (e *Emitter) Shutdown(ctx context.Context) {
	e.finish(ctx, true)
}

func (e *Emitter) finish(ctx context.Context, shutdown bool) {
	if e == nil || e.sink == nil {
		return
	}
	ctx = context.WithValue(ctx, bridge.Suppress{}, true)
	seen := make(map[Sink]bool)
	var visit func(Sink)
	visit = func(s Sink) {
		defer isolate("sink failed to finish pending writes")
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
		if reflect.ValueOf(s).Kind() == reflect.Pointer {
			if seen[s] {
				return
			}
			seen[s] = true
		}
		if shutdown {
			switch closer := s.(type) {
			case interface{ Shutdown(context.Context) }:
				closer.Shutdown(ctx)
				return
			case interface{ Shutdown(context.Context) error }:
				if closer.Shutdown(ctx) != nil {
					bridge.Warn("sink shutdown failed")
				}
				return
			}
		}
		switch flusher := s.(type) {
		case interface{ Flush(context.Context) }:
			flusher.Flush(ctx)
		case interface{ Flush(context.Context) error }:
			if flusher.Flush(ctx) != nil {
				bridge.Warn("sink flush failed")
			}
		}
	}
	visit(e.sink)
}

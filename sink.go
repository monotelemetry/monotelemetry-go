package mtel

import (
	"context"
	"maps"
	"reflect"
	"slices"

	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
)

type Sink interface {
	Emit(context.Context, Record) error
}

type SinkFunc func(context.Context, Record) error

func (s SinkFunc) Enabled(string) bool { return s != nil }

func (s SinkFunc) Emit(ctx context.Context, r Record) error {
	return s(ctx, r)
}

type multiSink []Sink

func MultiSink(sinks ...Sink) Sink {
	return multiSink(slices.Clone(sinks))
}

func selectSink(sink Sink, name string) Sink {
	switch s := sink.(type) {
	case nameFilterSink:
		if !s.accepts(name) {
			return nil
		}
		return selectSink(s.Sink, name)
	case filterSink:
		if next := selectSink(s.Sink, name); next != nil {
			return filterSink{next, s.accepts}
		}
	case traceIDSink:
		if next := selectSink(s.Sink, name); next != nil {
			return traceIDSink{next}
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

func (s multiSink) Emit(ctx context.Context, r Record) error {
	if target := selectSink(s, r.Name); target != nil {
		return target.Emit(ctx, r)
	}
	return nil
}

func (s multiSink) emit(ctx context.Context, r Record) error {
	var first error
	for _, next := range s {
		branch := r
		branch.Source = cloneFields(r.Source)
		branch.Body = cloneFields(r.Body)
		branch.Context = maps.Clone(r.Context)
		if err := next.Emit(ctx, branch); err != nil && first == nil {
			first = err
		}
	}
	return first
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

type nameFilterSink struct {
	Sink
	accepts func(string) bool
}

func NameFilterSink(next Sink, accepts func(string) bool) Sink {
	return nameFilterSink{next, accepts}
}

func (s nameFilterSink) Emit(ctx context.Context, r Record) error {
	if !s.accepts(r.Name) {
		return nil
	}
	return s.Sink.Emit(ctx, r)
}

type filterSink struct {
	Sink
	accepts func(Record) bool
}

func FilterSink(next Sink, accepts func(Record) bool) Sink {
	return filterSink{next, accepts}
}

func (s filterSink) Emit(ctx context.Context, r Record) error {
	if !s.accepts(r) {
		return nil
	}
	return s.Sink.Emit(ctx, r)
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
		switch sink := s.(type) {
		case multiSink:
			for _, child := range sink {
				visit(child)
			}
			return
		case nameFilterSink:
			visit(sink.Sink)
			return
		case filterSink:
			visit(sink.Sink)
			return
		case traceIDSink:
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

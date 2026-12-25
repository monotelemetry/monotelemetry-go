package mtel

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
)

type Sink interface {
	Enabled(name string) bool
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

func (s multiSink) Enabled(name string) bool {
	for _, next := range s {
		if next.Enabled(name) {
			return true
		}
	}
	return false
}

func (s multiSink) Emit(ctx context.Context, r Record) error {
	var failures []error
	for _, next := range s {
		if !next.Enabled(r.Name) {
			continue
		}
		branch := r
		branch.Source = cloneFields(r.Source)
		branch.Body = cloneFields(r.Body)
		branch.Context = maps.Clone(r.Context)
		if err := next.Emit(ctx, branch); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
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

func (s nameFilterSink) Enabled(name string) bool {
	return s.accepts(name) && s.Sink.Enabled(name)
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

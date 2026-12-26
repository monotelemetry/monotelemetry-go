package mtel

import (
	"context"
	"encoding"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
)

type Fields map[string]any

type Record struct {
	Time    time.Time         `json:"time"`
	Name    string            `json:"name"`
	Body    Fields            `json:"body"`
	Source  Fields            `json:"source"`
	Context map[string]string `json:"context"`
}

type Emitter struct {
	source  Fields
	sink    Sink
	mu      sync.Mutex
	pending *sinkError
}

var current atomic.Pointer[Emitter]

func Init(service string) error {
	return SetDefault(New(Fields{"service": service}, JSON(os.Stdout)))
}

func Default() *Emitter {
	return current.Load()
}

func SetDefault(e *Emitter) error {
	if e == nil {
		return errors.New("mtel: default emitter cannot be nil")
	}
	if !current.CompareAndSwap(nil, e) {
		return errors.New("mtel: default emitter already initialized")
	}
	return nil
}

func New(source Fields, sink Sink) *Emitter {
	return &Emitter{source: maps.Clone(source), sink: sink}
}

func JSON(w io.Writer) SinkFunc {
	var mu sync.Mutex
	enc := json.NewEncoder(w)
	return func(_ context.Context, r Record) error {
		mu.Lock()
		defer mu.Unlock()
		return enc.Encode(r)
	}
}

type emitterKey struct{}

func WithEmitter(ctx context.Context, e *Emitter) context.Context {
	return context.WithValue(ctx, emitterKey{}, e)
}

func EmitterFromContext(ctx context.Context) *Emitter {
	if e, _ := ctx.Value(emitterKey{}).(*Emitter); e != nil {
		return e
	}
	return Default()
}

type fieldsKey = bridge.FieldsKey

type bindings struct {
	values   map[string]string
	metadata map[string]string
}

func fields(ctx context.Context) bindings {
	b, _ := ctx.Value(fieldsKey{}).(bindings)
	return b
}

func With(ctx context.Context, key, value string) context.Context {
	b := fields(ctx)
	b.values = maps.Clone(b.values)
	if b.values == nil {
		b.values = make(map[string]string, 1)
	}
	b.values[key] = value
	if _, ok := b.metadata[key]; ok {
		b.metadata = maps.Clone(b.metadata)
		delete(b.metadata, key)
	}
	return context.WithValue(ctx, fieldsKey{}, b)
}

func Get(ctx context.Context, key string) (string, bool) {
	v, ok := fields(ctx).values[key]
	return v, ok
}

func Event(ctx context.Context, name string, body Fields) {
	EmitterFromContext(ctx).emit(ctx, name, body)
}

func (e *Emitter) Event(ctx context.Context, name string, body Fields) {
	e.emit(ctx, name, body)
}

func (e *Emitter) selectSink(ctx context.Context, name string) Sink {
	if e == nil || e.sink == nil || ctx.Value(bridge.Suppress{}) != nil {
		return nil
	}
	return selectSink(e.sink, name)
}

func (e *Emitter) emit(ctx context.Context, name string, body Fields) {
	sink := e.selectSink(ctx, name)
	if sink == nil {
		return
	}
	var pcs [1]uintptr
	runtime.Callers(3, pcs[:])
	ctx, source := bridge.Caller(ctx, pcs[0])
	var copied bool
	for key, item := range body {
		switch v := item.(type) {
		case json.Marshaler, encoding.TextMarshaler:
			continue
		case error:
			if value := reflect.ValueOf(v); value.Kind() == reflect.Pointer && value.IsNil() {
				continue
			}
			if !copied {
				body = maps.Clone(body)
				copied = true
			}
			body[key] = v.Error()
		}
	}
	ctx = context.WithValue(ctx, bridge.Suppress{}, bridge.NativeEvent{})
	if err := e.capture(ctx, sink, Record{Name: name, Body: body, Source: source}, true); err != nil {
		e.mu.Lock()
		if e.pending == nil {
			e.pending = &sinkError{cause: err}
		}
		e.pending.count++
		e.mu.Unlock()
	}
}

func (e *Emitter) Capture(ctx context.Context, r Record) error {
	sink := e.selectSink(ctx, r.Name)
	if sink == nil {
		return nil
	}
	generated := ctx.Value(bridge.LogKey{}) != nil || ctx.Value(bridge.SpanKey{}) != nil
	return e.capture(context.WithValue(ctx, bridge.Suppress{}, true), sink, r, generated)
}

func (e *Emitter) capture(ctx context.Context, sink Sink, r Record, generated bool) error {
	if r.Time.IsZero() {
		r.Time = time.Now()
	}
	r.Time = r.Time.UTC()
	source := make(Fields, len(e.source)+len(r.Source))
	defaults, explicit := e.source, r.Source
	if generated {
		defaults, explicit = r.Source, e.source
	}
	maps.Copy(source, defaults)
	maps.Copy(source, explicit)
	r.Source = source
	meta := fields(ctx).values
	inherited := make(map[string]string, len(meta)+len(r.Context))
	maps.Copy(inherited, meta)
	maps.Copy(inherited, r.Context)
	r.Context = inherited
	if r.Body == nil {
		r.Body = Fields{}
	}
	return sink.Emit(ctx, r)
}

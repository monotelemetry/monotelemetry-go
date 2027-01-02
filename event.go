// Package mtel records application events. Pass a context.Context through related work to share IDs and select a local emitter.
package mtel

import (
	"context"
	"encoding"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"go.monotelemetry.io/mtel/internal/baggage"
	"go.monotelemetry.io/mtel/internal/bridge"
)

// Fields holds JSON-compatible body or source values.
type Fields map[string]any

// Record describes one occurrence. Its context contains the shared IDs active at emission.
type Record struct {
	// Time marks the occurrence in UTC. Capture fills a zero value.
	Time time.Time `json:"time"`
	// Name identifies what occurred.
	Name string `json:"name"`
	// Body holds values specific to this occurrence.
	Body Fields `json:"body"`
	// Source describes where the event originated.
	Source Fields `json:"source"`
	// Context holds shared string fields for related work.
	Context map[string]string `json:"context"`
}

// Emitter combines source defaults with a destination. Use New for an independent emitter.
type Emitter struct {
	source Fields
	sink   Sink
	closed *atomic.Bool
}

var current atomic.Pointer[Emitter]
var install sync.Once

// Init installs a process default with a service source field. It returns an error if the sink is nil or a default already exists.
func Init(service string, sink Sink) error {
	if sink == nil {
		return errors.New("mtel: default emitter requires a sink")
	}
	return setDefault(func() *Emitter { return New(Fields{"service": service}, sink) })
}

// Default returns the process emitter, or nil before initialization.
func Default() *Emitter {
	return current.Load()
}

// SetDefault installs a configured emitter once. A nil emitter or sink is invalid.
func SetDefault(e *Emitter) error {
	if e == nil {
		return errors.New("mtel: default emitter cannot be nil")
	}
	if e.sink == nil {
		return errors.New("mtel: default emitter requires a sink")
	}
	return setDefault(func() *Emitter { return e })
}

func setDefault(create func() *Emitter) error {
	installed := false
	install.Do(func() {
		current.Store(create())
		installed = true
	})
	if !installed {
		return errors.New("mtel: default emitter already initialized")
	}
	return nil
}

// New creates an emitter without installing it as the default. It copies the top level of source.
// Leave nested values unchanged while the emitter uses them.
func New(source Fields, sink Sink) *Emitter {
	eachSink(sink, func(s Sink) {
		if owners := bridge.OwnersOf(s); owners != nil {
			owners.Add(1)
		}
	})
	return &Emitter{source: maps.Clone(source), sink: sink, closed: new(atomic.Bool)}
}

type emitterKey struct{}

// WithEmitter selects e for events using the returned context, preserving the current IDs.
func WithEmitter(ctx context.Context, e *Emitter) context.Context {
	return context.WithValue(ctx, emitterKey{}, e)
}

// EmitterFromContext returns the local emitter or falls back to Default.
func EmitterFromContext(ctx context.Context) *Emitter {
	if e, _ := ctx.Value(emitterKey{}).(*Emitter); e != nil {
		return e
	}
	return Default()
}

// With returns a child context with a new or replacement value. An empty key leaves ctx unchanged.
func With(ctx context.Context, key, value string) context.Context {
	if key == "" {
		return ctx
	}
	b := baggage.Fields(ctx)
	b.Values = maps.Clone(b.Values)
	if b.Values == nil {
		b.Values = make(map[string]string, 1)
	}
	b.Values[key] = value
	if _, ok := b.Metadata[key]; ok {
		b.Metadata = maps.Clone(b.Metadata)
		delete(b.Metadata, key)
	}
	return context.WithValue(ctx, baggage.Key{}, b)
}

// Get looks up a shared field. The boolean distinguishes an empty value from an absent key.
func Get(ctx context.Context, key string) (string, bool) {
	v, ok := baggage.Fields(ctx).Values[key]
	return v, ok
}

// Event records an occurrence with the local or default emitter. With neither configured it does nothing.
func Event(ctx context.Context, name string, body Fields) {
	EmitterFromContext(ctx).emit(ctx, name, body)
}

// Event uses e for this event and inherits shared fields from ctx.
func (e *Emitter) Event(ctx context.Context, name string, body Fields) {
	e.emit(ctx, name, body)
}

func (e *Emitter) selectSink(ctx context.Context, name string) Sink {
	if e == nil || e.sink == nil || e.closed.Load() || ctx.Value(bridge.Suppress{}) != nil {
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
	source, _ := bridge.Caller(pcs[0])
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
			body[key] = bridge.ErrorText(v)
		}
	}
	e.capture(ctx, sink, Record{Name: name, Body: body, Source: source}, true)
}

// Capture delivers an existing record, filling missing time, source and context from the clock, emitter and ctx.
func (e *Emitter) Capture(ctx context.Context, r Record) {
	sink := e.selectSink(ctx, r.Name)
	if sink == nil {
		return
	}
	generated := ctx.Value(bridge.Generated{}) != nil
	e.capture(ctx, sink, r, generated)
}

func (e *Emitter) capture(ctx context.Context, sink Sink, r Record, generated bool) {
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
	meta := baggage.Fields(ctx).Values
	inherited := make(map[string]string, len(meta)+len(r.Context))
	maps.Copy(inherited, meta)
	for key, value := range r.Context {
		if key != "" {
			inherited[key] = value
		}
	}
	r.Context = inherited
	if r.Body == nil {
		r.Body = Fields{}
	}
	sink.Emit(context.WithValue(ctx, bridge.Suppress{}, true), r)
}

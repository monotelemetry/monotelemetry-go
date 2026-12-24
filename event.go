package mtel

import (
	"context"
	"encoding/json"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Fields map[string]any

type Record struct {
	Time    time.Time         `json:"time"`
	Name    string            `json:"name"`
	Source  map[string]string `json:"source"`
	Context map[string]string `json:"context"`
	Body    Fields            `json:"body"`
}

type Sink func(context.Context, Record) error

type Emitter struct {
	source map[string]string
	sink   Sink
}

var current atomic.Pointer[Emitter]

func Init(service string) {
	SetDefault(New(map[string]string{"service": service}, JSON(os.Stdout)))
}

func SetDefault(e *Emitter) {
	current.Store(e)
}

func New(source map[string]string, sink Sink) *Emitter {
	return &Emitter{source: maps.Clone(source), sink: sink}
}

func JSON(w io.Writer) Sink {
	var mu sync.Mutex
	enc := json.NewEncoder(w)
	return func(_ context.Context, r Record) error {
		mu.Lock()
		defer mu.Unlock()
		return enc.Encode(r)
	}
}

type fieldsKey struct{}

func fields(ctx context.Context) map[string]string {
	f, _ := ctx.Value(fieldsKey{}).(map[string]string)
	return f
}

func With(ctx context.Context, key, value string) context.Context {
	m := maps.Clone(fields(ctx))
	if m == nil {
		m = make(map[string]string, 1)
	}
	m[key] = value
	return context.WithValue(ctx, fieldsKey{}, m)
}

func Get(ctx context.Context, key string) (string, bool) {
	v, ok := fields(ctx)[key]
	return v, ok
}

func Event(ctx context.Context, name string, body Fields) error {
	return current.Load().emit(ctx, name, body)
}

func (e *Emitter) Event(ctx context.Context, name string, body Fields) error {
	return e.emit(ctx, name, body)
}

func (e *Emitter) emit(ctx context.Context, name string, body Fields) error {
	if e == nil || e.sink == nil {
		return nil
	}
	source := make(map[string]string, len(e.source)+2)
	maps.Copy(source, e.source)
	if pc, file, line, ok := runtime.Caller(2); ok {
		source["location"] = filepath.Base(file) + ":" + strconv.Itoa(line)
		if fn := runtime.FuncForPC(pc); fn != nil {
			path := fn.Name()
			pkg, _, _ := strings.Cut(path[strings.LastIndexByte(path, '/')+1:], ".")
			source["component"] = pkg
		}
	}
	meta := fields(ctx)
	inherited := make(map[string]string, len(meta))
	maps.Copy(inherited, meta)
	if body == nil {
		body = Fields{}
	}
	return e.sink(ctx, Record{
		Time:    time.Now().UTC(),
		Name:    name,
		Source:  source,
		Context: inherited,
		Body:    body,
	})
}

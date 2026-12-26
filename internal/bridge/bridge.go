package bridge

import (
	"context"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
)

type Suppress struct{}
type NativeEvent struct{}
type FieldsKey struct{}
type FunctionKey struct{}
type LogKey struct{}
type SpanKey struct{}

type Log struct {
	Overrides map[string]string
	Named     bool
	ErrorPath []string
	Stack     bool
}

type Span struct {
	Scope             string
	Version           string
	ScopeSchema       string
	ScopeAttributes   map[string]any
	ResourceSchema    string
	Resource          map[string]any
	Event             bool
	DroppedAttributes int
}

var traceID atomic.Pointer[func(context.Context) string]

func RegisterTraceID(resolve func(context.Context) string) {
	traceID.Store(&resolve)
}

func ActiveTraceID(ctx context.Context) string {
	if resolve := traceID.Load(); resolve != nil {
		return (*resolve)(ctx)
	}
	return ""
}

func Caller(ctx context.Context, pc uintptr) (context.Context, map[string]any) {
	if pc == 0 {
		return ctx, nil
	}
	source := make(map[string]any, 2)
	frame, _ := runtime.CallersFrames([]uintptr{pc}).Next()
	if frame.File != "" {
		source["location"] = filepath.Base(frame.File) + ":" + strconv.Itoa(frame.Line)
	}
	if path := frame.Function; path != "" {
		pkg, _, _ := strings.Cut(path[strings.LastIndexByte(path, '/')+1:], ".")
		source["component"] = pkg
		ctx = context.WithValue(ctx, FunctionKey{}, path)
	}
	return ctx, source
}

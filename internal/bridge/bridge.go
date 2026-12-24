package bridge

import (
	"context"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

type Suppress struct{}
type FieldsKey struct{}
type FunctionKey struct{}
type LogKey struct{}
type SpanKey struct{}

type Log struct {
	Severity  int
	Named     bool
	ErrorPath []string
	ErrorType string
	TypeKey   string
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

func Caller(ctx context.Context, pc uintptr) (context.Context, map[string]string) {
	if pc == 0 {
		return ctx, nil
	}
	source := make(map[string]string, 2)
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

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
type Generated struct{}

type Bindings struct {
	Values   map[string]string
	Metadata map[string]string
}

func Fields(ctx context.Context) Bindings {
	b, _ := ctx.Value(FieldsKey{}).(Bindings)
	return b
}

func Caller(pc uintptr) map[string]any {
	if pc == 0 {
		return nil
	}
	source := make(map[string]any, 3)
	frame, _ := runtime.CallersFrames([]uintptr{pc}).Next()
	if frame.File != "" {
		source["code_location"] = filepath.Base(frame.File) + ":" + strconv.Itoa(frame.Line)
	}
	if path := frame.Function; path != "" {
		pkg, _, _ := strings.Cut(path[strings.LastIndexByte(path, '/')+1:], ".")
		source["component"] = pkg
		source["function"] = path
	}
	return source
}

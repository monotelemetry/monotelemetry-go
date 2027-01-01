package bridge

import (
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
)

type Suppress struct{}

type Generated struct{}

func Caller(pc uintptr) (map[string]any, string) {
	if pc == 0 {
		return nil, ""
	}
	source := make(map[string]any, 2)
	frame, _ := runtime.CallersFrames([]uintptr{pc}).Next()
	if frame.File != "" {
		source["code_location"] = filepath.Base(frame.File) + ":" + strconv.Itoa(frame.Line)
	}
	if path := frame.Function; path != "" {
		pkg, _, _ := strings.Cut(path[strings.LastIndexByte(path, '/')+1:], ".")
		source["component"] = pkg
	}
	return source, frame.Function
}

type Owners struct {
	count atomic.Int64
}

func (o *Owners) owners() *atomic.Int64 { return &o.count }

func OwnersOf(s any) *atomic.Int64 {
	if w, ok := s.(interface{ owners() *atomic.Int64 }); ok {
		return w.owners()
	}
	return nil
}

package bridge

import (
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

type Suppress struct{}
type FieldsKey struct{}
type LogSeverityKey struct{}

func Caller(pc uintptr) map[string]string {
	if pc == 0 {
		return nil
	}
	source := make(map[string]string, 2)
	frame, _ := runtime.CallersFrames([]uintptr{pc}).Next()
	if frame.File != "" {
		source["location"] = filepath.Base(frame.File) + ":" + strconv.Itoa(frame.Line)
	}
	if path := frame.Function; path != "" {
		pkg, _, _ := strings.Cut(path[strings.LastIndexByte(path, '/')+1:], ".")
		source["component"] = pkg
	}
	return source
}

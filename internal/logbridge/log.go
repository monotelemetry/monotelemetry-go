package logbridge

import (
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"reflect"
	"slices"
	"time"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/internal/bridge"
)

func JSONValue(value any) any {
	switch n := value.(type) {
	case nil, bool, string, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, uintptr, time.Duration, []byte:
		return value
	case float64:
		if !math.IsNaN(n) && !math.IsInf(n, 0) {
			return n
		}
	case float32:
		if !math.IsNaN(float64(n)) && !math.IsInf(float64(n), 0) {
			return n
		}
	}
	defer func() {
		if recover() != nil {
			bridge.Warn("could not format a log field, using null")
		}
	}()
	data, err := json.Marshal(value)
	if err != nil {
		return "!ERROR:" + err.Error()
	}
	return json.RawMessage(data)
}

type Fields struct {
	Logger     string
	Stacktrace string
	errorPath  []string
	errorType  string
}

func (f Fields) primaryError() bool {
	return len(f.errorPath) == 1 && f.errorPath[0] == "error"
}

func (f *Fields) Field(path []string, key string, err error) bool {
	if err != nil {
		v := reflect.ValueOf(err)
		if v.Kind() != reflect.Pointer || !v.IsNil() {
			if !f.primaryError() || len(path) == 0 && key == "error" {
				f.errorType = v.Type().String()
				f.errorPath = append(slices.Clip(path), key)
			}
			return true
		}
	}
	if len(f.errorPath) > len(path) && f.errorPath[len(path)] == key && slices.Equal(f.errorPath[:len(path)], path) {
		f.errorType = ""
		f.errorPath = nil
	}
	return false
}

func (f Fields) Emit(ctx context.Context, emitter *mtel.Emitter, at time.Time, pc uintptr, level, message string, body mtel.Fields) {
	if emitter == nil {
		emitter = mtel.EmitterFromContext(ctx)
	}
	var name string
	for _, key := range []string{"event_name", "event.name"} {
		if len(f.errorPath) > 0 && f.errorPath[0] == key {
			continue
		}
		value, _ := body[key].(string)
		if value != "" && (name == "" || name == value) {
			name = value
			delete(body, key)
		}
	}
	if name == "" {
		name = "log"
	}
	set := func(key, value string) {
		if _, exists := body[key]; !exists {
			body[key] = value
		}
	}
	set(slog.LevelKey, level)
	set(slog.MessageKey, message)
	if _, exists := body["error"]; f.errorType != "" && (!exists || f.primaryError()) {
		set("error_type", f.errorType)
	}
	if f.Logger != "" {
		set("logger", f.Logger)
	}
	if f.Stacktrace != "" {
		set("stacktrace", f.Stacktrace)
	}
	source, function := bridge.Caller(pc)
	if function != "" {
		source["function"] = function
	}
	ctx = context.WithValue(ctx, bridge.Generated{}, true)
	emitter.Capture(context.WithoutCancel(ctx), mtel.Record{Time: at, Name: name, Body: body, Source: source})
}

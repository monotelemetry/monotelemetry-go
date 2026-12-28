package mtel

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.monotelemetry.io/mtel/internal/bridge"
	"golang.org/x/term"
)

// TerminalSink prints one line per event on standard error. The zero value includes caller location and detects terminal color support.
type TerminalSink struct {
	// ShowSource includes all source fields in addition to the caller location.
	ShowSource bool
	// Color overrides terminal and NO_COLOR detection when non-nil.
	Color *bool
}

// Emit formats a record and writes it to standard error.
func (s TerminalSink) Emit(ctx context.Context, r Record) {
	color := false
	if s.Color != nil {
		color = *s.Color
	} else if _, disabled := os.LookupEnv("NO_COLOR"); !disabled {
		color = term.IsTerminal(int(os.Stderr.Fd()))
	}

	_, _ = os.Stderr.WriteString(s.line(ctx, r, color))
}

func (s TerminalSink) line(ctx context.Context, r Record, color bool) string {
	label := "EVENT"
	skipLevel := false
	if log, ok := ctx.Value(bridge.LogKey{}).(bridge.Log); ok {
		level, override := log.Overrides["level"]
		if !override {
			level, skipLevel = r.Body["level"].(string)
		}
		if level != "" {
			label = strings.ToUpper(level)
		}
	}

	var line strings.Builder
	line.WriteString(r.Time.UTC().Format(time.RFC3339Nano))
	line.WriteByte(' ')
	if color {
		code := 36
		switch label {
		case "ERROR":
			code = 31
		case "WARN":
			code = 33
		case "INFO":
			code = 32
		case "DEBUG":
			code = 35
		case "TRACE":
			code = 90
		}
		fmt.Fprintf(&line, "\x1b[%dm", code)
	}
	fmt.Fprintf(&line, "%-5s", terminalLabel(label))
	if color {
		line.WriteString("\x1b[0m")
	}
	line.WriteByte(' ')
	line.WriteString(terminalLabel(r.Name))
	field := func(key string, value any) {
		line.WriteByte(' ')
		line.WriteString(terminalLabel(key))
		line.WriteByte('=')
		data, err := json.Marshal(value)
		if err != nil {
			bridge.Warn("TerminalSink could not serialize a field, using null")
			line.WriteString("null")
			return
		}
		line.Write(data)
	}
	for _, key := range slices.Sorted(maps.Keys(r.Body)) {
		if key != "level" || !skipLevel {
			field(key, r.Body[key])
		}
	}
	for _, key := range slices.Sorted(maps.Keys(r.Source)) {
		if s.ShowSource || key == "component" || key == "code_location" {
			field(key, r.Source[key])
		}
	}
	for _, key := range slices.Sorted(maps.Keys(r.Context)) {
		field(key, r.Context[key])
	}
	line.WriteByte('\n')
	return line.String()
}

func terminalLabel(value string) string {
	quoted := strconv.Quote(value)
	return quoted[1 : len(quoted)-1]
}

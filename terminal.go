package mtel

import (
	"context"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"

	"go.monotelemetry.io/mtel/internal/bridge"
	"golang.org/x/term"
)

// TerminalSink writes UTC time, event name, body and context.* fields to standard error.
// The zero value hides source fields and detects terminal color support.
type TerminalSink struct {
	// ShowSource includes source.* fields, including the caller location.
	ShowSource bool
	// Color overrides terminal and NO_COLOR detection when non-nil.
	Color *bool
}

// Emit formats a record and writes it to standard error.
func (s TerminalSink) Emit(_ context.Context, r Record) {
	color := false
	if s.Color != nil {
		color = *s.Color
	} else if _, disabled := os.LookupEnv("NO_COLOR"); !disabled {
		color = term.IsTerminal(int(os.Stderr.Fd()))
	}

	var dim, accent, reset string
	if color {
		dim, accent, reset = "\x1b[2m", "\x1b[1;32m", "\x1b[0m"
	}
	var line strings.Builder
	line.WriteString(dim)
	line.WriteString(r.Time.UTC().Format("2006-01-02T15:04:05.000Z"))
	line.WriteString(reset)
	line.WriteByte(' ')
	line.WriteString(accent)
	line.WriteString(terminalLabel(r.Name))
	line.WriteString(reset)
	field := func(prefix, key string, value any) {
		line.WriteByte(' ')
		line.WriteString(dim)
		line.WriteString(prefix)
		line.WriteString(terminalLabel(key))
		line.WriteByte('=')
		line.WriteString(reset)
		data, err := bridge.Marshal(value)
		if err != nil {
			bridge.Warn("TerminalSink could not serialize a field, using null")
			line.WriteString("null")
			return
		}
		line.Write(data)
	}
	for _, key := range slices.Sorted(maps.Keys(r.Body)) {
		field("", key, r.Body[key])
	}
	if s.ShowSource {
		for _, key := range slices.Sorted(maps.Keys(r.Source)) {
			field("source.", key, r.Source[key])
		}
	}
	for _, key := range slices.Sorted(maps.Keys(r.Context)) {
		field("context.", key, r.Context[key])
	}
	line.WriteByte('\n')
	_, _ = os.Stderr.WriteString(line.String())
}

func terminalLabel(value string) string {
	quoted := strconv.Quote(value)
	return quoted[1 : len(quoted)-1]
}

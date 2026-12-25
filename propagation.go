package mtel

import (
	"context"
	"maps"
	"regexp"
	"strings"

	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
)

type remoteTrace struct {
	parent string
	state  string
}

type remoteTraceKey struct{}

var parentFormat = regexp.MustCompile(`^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}(-[!-~]+)?$`)

var stateKey = regexp.MustCompile(`^([a-z][a-z0-9_*/-]{0,255}|[a-z0-9][a-z0-9_*/-]{0,240}@[a-z][a-z0-9_*/-]{0,13})$`)
var stateValue = regexp.MustCompile(`^[\x20-\x7e]{1,256}$`)

func Propagation() Propagator {
	return Propagator{}
}

func (p Propagator) WithTraceContext(enabled bool) Propagator {
	p.noTrace = !enabled
	return p
}

func parseTrace(parents, states []string) remoteTrace {
	if len(parents) != 1 {
		return remoteTrace{}
	}
	parent := strings.Trim(parents[0], " \t")
	if len(parent) > 512 || strings.Contains(parent, ",") || !parentFormat.MatchString(parent) ||
		parent[:2] == "ff" || (parent[:2] == "00" && len(parent) != 55) ||
		parent[3:35] == "00000000000000000000000000000000" || parent[36:52] == "0000000000000000" {
		return remoteTrace{}
	}
	incoming := remoteTrace{parent: parent}
	if len(states) == 0 {
		return incoming
	}
	state := strings.Join(states, ",")
	if len(state) > maxBytes {
		return incoming
	}
	seen := make(map[string]bool)
	for member := range strings.SplitSeq(state, ",") {
		part := strings.Trim(member, " \t")
		if part == "" {
			continue
		}
		key, value, ok := strings.Cut(part, "=")
		if !ok || len(seen) == 32 || seen[key] || !stateKey.MatchString(key) {
			return incoming
		}
		if !stateValue.MatchString(value) || strings.Contains(value, "=") {
			return incoming
		}
		seen[key] = true
	}
	if len(seen) != 0 {
		incoming.state = state
	}
	return incoming
}

func (p Propagator) ExtractTrace(ctx context.Context, parents, states []string) context.Context {
	var incoming remoteTrace
	if !p.noTrace {
		incoming = parseTrace(parents, states)
	}
	if incoming.parent == "" && ctx.Value(remoteTraceKey{}) == nil {
		return ctx
	}
	return context.WithValue(ctx, remoteTraceKey{}, incoming)
}

func (p Propagator) InjectTrace(ctx context.Context) (parent, state string) {
	if p.noTrace {
		return "", ""
	}
	remote, _ := ctx.Value(remoteTraceKey{}).(remoteTrace)
	if remote.parent != "" && bridge.ActiveTraceID(ctx) != "" {
		return "", ""
	}
	return remote.parent, remote.state
}

type traceIDSink struct{ Sink }

func TraceIdSink(next Sink) Sink { return traceIDSink{next} }

func (s traceIDSink) Emit(ctx context.Context, record Record) error {
	if _, exists := record.Context["trace_id"]; exists {
		return s.Sink.Emit(ctx, record)
	}
	id := bridge.ActiveTraceID(ctx)
	if id == "" {
		remote, _ := ctx.Value(remoteTraceKey{}).(remoteTrace)
		if remote.parent == "" {
			return s.Sink.Emit(ctx, record)
		}
		id = remote.parent[3:35]
	}
	fields := make(map[string]string, len(record.Context)+1)
	maps.Copy(fields, record.Context)
	fields["trace_id"] = id
	record.Context = fields
	return s.Sink.Emit(ctx, record)
}

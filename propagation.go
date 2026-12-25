package mtel

import (
	"context"
	"maps"
	"regexp"
	"strings"

	"go.opentelemetry.io/otel/trace"
)

type remoteTrace struct {
	parent string
	state  string
}

type remoteTraceKey struct{}

var parentFormat = regexp.MustCompile(`^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}(-[!-~]+)?$`)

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
	var parts []string
	for member := range strings.SplitSeq(state, ",") {
		if part := strings.Trim(member, " \t"); part != "" {
			if len(parts) >= 32 {
				return incoming
			}
			parts = append(parts, part)
		}
	}
	if ts, err := trace.ParseTraceState(strings.Join(parts, ",")); err == nil && ts.Len() > 0 {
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
	if p.noTrace || trace.SpanContextFromContext(ctx).IsValid() {
		return "", ""
	}
	remote, _ := ctx.Value(remoteTraceKey{}).(remoteTrace)
	return remote.parent, remote.state
}

type traceIDSink struct{ Sink }

func TraceIdSink(next Sink) Sink { return traceIDSink{next} }

func (s traceIDSink) Emit(ctx context.Context, record Record) error {
	if _, exists := record.Context["trace_id"]; exists {
		return s.Sink.Emit(ctx, record)
	}
	var id string
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		id = sc.TraceID().String()
	} else if remote, ok := ctx.Value(remoteTraceKey{}).(remoteTrace); ok && remote.parent != "" {
		id = remote.parent[3:35]
	} else {
		return s.Sink.Emit(ctx, record)
	}
	fields := make(map[string]string, len(record.Context)+1)
	maps.Copy(fields, record.Context)
	fields["trace_id"] = id
	record.Context = fields
	return s.Sink.Emit(ctx, record)
}

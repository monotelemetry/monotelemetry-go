package propagation

import (
	"context"
	"regexp"
	"strings"
)

type remoteTrace struct {
	parent string
	state  string
}

type remoteTraceKey struct{}

var parentFormat = regexp.MustCompile(`^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}(-[!-~]+)?$`)

var stateKey = regexp.MustCompile(`^([a-z][a-z0-9_*/-]{0,255}|[a-z0-9][a-z0-9_*/-]{0,240}@[a-z][a-z0-9_*/-]{0,13})$`)
var stateValue = regexp.MustCompile(`^[\x20-\x7e]{1,256}$`)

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

// ExtractTrace reads traceparent and tracestate into ctx for forwarding, separate from event fields.
func (p Propagator) ExtractTrace(ctx context.Context, parents, states []string) context.Context {
	incoming := parseTrace(parents, states)
	if incoming.parent == "" && ctx.Value(remoteTraceKey{}) == nil {
		return ctx
	}
	return context.WithValue(ctx, remoteTraceKey{}, incoming)
}

// InjectTrace returns the stored traceparent and tracestate for forwarding. Use them only when neither outgoing header is set.
func (p Propagator) InjectTrace(ctx context.Context) (parent, state string) {
	remote, _ := ctx.Value(remoteTraceKey{}).(remoteTrace)
	return remote.parent, remote.state
}

// TraceID returns the forwarded trace ID or an empty string if no valid traceparent was received.
func TraceID(ctx context.Context) string {
	remote, _ := ctx.Value(remoteTraceKey{}).(remoteTrace)
	if remote.parent == "" {
		return ""
	}
	return remote.parent[3:35]
}

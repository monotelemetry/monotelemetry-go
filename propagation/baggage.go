// Package propagation carries W3C Baggage and Trace Context across trusted calls. Use mtelhttp or mtelgrpc for standard transports.
package propagation

import (
	"context"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"go.monotelemetry.io/mtel/internal/baggage"
	"golang.org/x/text/encoding/unicode"
)

// Option disables one protocol in a transport. By default both are enabled.
type Option uint8

const (
	// WithoutBaggage skips receiving and injecting Baggage.
	WithoutBaggage Option = iota + 1
	// WithoutTraceContext skips receiving and injecting Trace Context.
	WithoutTraceContext
)

const (
	maxBytes   = 8192
	maxMembers = 64
)

var token = regexp.MustCompile("^[a-zA-Z0-9!#$%&'*+.^_`|~-]+$")

func validValue(raw string) bool {
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c < 33 || c > 126 || c == '"' || c == '\\' || c == ',' || c == ';' {
			return false
		}
	}
	return true
}

func properties(raw string) (string, bool) {
	var result strings.Builder
	for part := range strings.SplitSeq(raw, ";") {
		key, value, hasValue := strings.Cut(part, "=")
		key = strings.Trim(key, " \t")
		if !token.MatchString(key) {
			return "", false
		}
		result.WriteByte(';')
		result.WriteString(key)
		if hasValue {
			value = strings.Trim(value, " \t")
			if !validValue(value) {
				return "", false
			}
			if _, err := url.PathUnescape(value); err != nil {
				return "", false
			}
			result.WriteByte('=')
			result.WriteString(value)
		}
	}
	return result.String(), true
}

func parseMember(member string) (string, string, string, bool) {
	pair, raw, hasProperties := strings.Cut(member, ";")
	key, value, ok := strings.Cut(pair, "=")
	key = strings.Trim(key, " \t")
	if !ok || !token.MatchString(key) {
		return "", "", "", false
	}
	value = strings.Trim(value, " \t")
	if !validValue(value) {
		return "", "", "", false
	}
	var suffix string
	if hasProperties {
		suffix, ok = properties(raw)
		if !ok {
			return "", "", "", false
		}
	}
	decoded, err := url.PathUnescape(value)
	if err != nil {
		return "", "", "", false
	}
	if !utf8.ValidString(decoded) {
		decoded, err = unicode.UTF8.NewDecoder().String(decoded)
		if err != nil {
			return "", "", "", false
		}
	}

	return key, decoded, suffix, true
}

// Inject merges shared fields into outgoing Baggage, keeping existing members and their properties. An empty result leaves outgoing headers untouched, including when a merge exceeds the wire limits.
func Inject(ctx context.Context, existing []string) string {
	current := baggage.Fields(ctx)
	values := current.Values
	n := 0
	seen := map[string]bool{}
	var out strings.Builder
	for _, line := range existing {
		if line == "" {
			continue
		}
		if out.Len() > 0 {
			out.WriteByte(',')
		}
		if len(line) > maxBytes-out.Len() {
			return ""
		}
		out.WriteString(line)
		for member := range strings.SplitSeq(line, ",") {
			n++
			if n > maxMembers {
				return ""
			}
			if key, _, _, ok := parseMember(member); ok {
				seen[key] = true
			}
		}
	}
	initial := out.Len()
	for _, k := range slices.Sorted(maps.Keys(values)) {
		v := values[k]
		if seen[k] || !token.MatchString(k) {
			continue
		}
		if n == maxMembers || len(v)+len(k)+1 > maxBytes-out.Len() {
			return ""
		}
		if !utf8.ValidString(v) {
			continue
		}
		v = strings.ReplaceAll(url.PathEscape(v), "=", "%3D")
		member := k + "=" + v + current.Metadata[k]
		if out.Len() > 0 {
			out.WriteByte(',')
		}
		if len(member) > maxBytes-out.Len() {
			return ""
		}
		out.WriteString(member)
		n++
	}
	if out.Len() == initial && len(existing) < 2 {
		return ""
	}
	return out.String()
}

// Extract adds missing fields from incoming Baggage without replacing local values.
func Extract(ctx context.Context, headers []string) context.Context {
	if len(headers) == 0 {
		return ctx
	}
	size, n := 0, 0
	local := baggage.Fields(ctx)
	var incoming baggage.Bindings
	for _, line := range headers {
		size += len(line) + 1
		if size > maxBytes+1 {
			return ctx
		}
		for member := range strings.SplitSeq(line, ",") {
			n++
			if n > maxMembers {
				return ctx
			}
			key, decoded, suffix, ok := parseMember(member)
			if !ok {
				continue
			}
			if _, ok := local.Values[key]; ok {
				continue
			}
			if incoming.Values == nil {
				incoming.Values = make(map[string]string, len(local.Values)+1)
				maps.Copy(incoming.Values, local.Values)
				incoming.Metadata = maps.Clone(local.Metadata)
			}
			incoming.Values[key] = decoded
			if suffix == "" {
				delete(incoming.Metadata, key)
				continue
			}
			if incoming.Metadata == nil {
				incoming.Metadata = make(map[string]string)
			}
			incoming.Metadata[key] = suffix
		}
	}
	if incoming.Values == nil {
		return ctx
	}
	return context.WithValue(ctx, baggage.Key{}, incoming)
}

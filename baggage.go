package mtel

import (
	"context"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"golang.org/x/text/encoding/unicode"
)

const (
	maxBytes   = 8192
	maxMembers = 64
)

type Propagator struct {
	BaggageOnly bool
}

var token = regexp.MustCompile("^[a-zA-Z0-9!#$%&'*+.^_`|~-]+$")

func validKey(key string) bool {
	switch key {
	case "", "trace_id", "span_id", "trace_flags", "traceId", "spanId", "traceFlags":
		return false
	}
	return !strings.EqualFold(key, "traceparent") && !strings.EqualFold(key, "tracestate") && token.MatchString(key)
}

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

func (p Propagator) Inject(ctx context.Context, existing []string) string {
	current := fields(ctx)
	values := current.values
	if len(values) == 0 {
		return ""
	}
	size, n := 0, 0
	seen := map[string]bool{}
	for _, line := range existing {
		size += len(line) + 1
		if size >= maxBytes {
			return ""
		}
		for member := range strings.SplitSeq(line, ",") {
			n++
			if n >= maxMembers {
				return ""
			}
			key, _, _ := strings.Cut(member, "=")
			seen[strings.TrimSpace(key)] = true
		}
	}
	var out strings.Builder
	for _, k := range slices.Sorted(maps.Keys(values)) {
		if !validKey(k) {
			continue
		}
		v := values[k]
		if seen[k] || len(v)+len(k)+1 > maxBytes-size || !utf8.ValidString(v) {
			continue
		}
		v = strings.ReplaceAll(url.PathEscape(v), "=", "%3D")
		member := k + "=" + v + current.metadata[k]
		if len(member)+size > maxBytes {
			continue
		}
		if out.Len() > 0 {
			out.WriteByte(',')
		}
		out.WriteString(member)
		size += len(member) + 1
		n++
		if n >= maxMembers || size >= maxBytes {
			break
		}
	}
	return out.String()
}

func (p Propagator) Extract(ctx context.Context, headers []string) context.Context {
	if len(headers) == 0 {
		return ctx
	}
	size, n := 0, 0
	local := fields(ctx)
	var incoming bindings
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
			pair, raw, hasProperties := strings.Cut(member, ";")
			key, value, ok := strings.Cut(pair, "=")
			key = strings.Trim(key, " \t")
			if !ok || !validKey(key) {
				continue
			}
			if _, ok := local.values[key]; ok {
				continue
			}
			value = strings.Trim(value, " \t")
			if !validValue(value) {
				continue
			}
			var suffix string
			if hasProperties {
				suffix, ok = properties(raw)
				if !ok {
					continue
				}
			}
			decoded, err := url.PathUnescape(value)
			if err != nil {
				continue
			}
			if !utf8.ValidString(decoded) {
				decoded, err = unicode.UTF8.NewDecoder().String(decoded)
				if err != nil {
					continue
				}
			}
			if incoming.values == nil {
				incoming.values = make(map[string]string, len(local.values)+1)
				maps.Copy(incoming.values, local.values)
				incoming.metadata = maps.Clone(local.metadata)
			}
			incoming.values[key] = decoded
			if suffix == "" {
				delete(incoming.metadata, key)
				continue
			}
			if incoming.metadata == nil {
				incoming.metadata = make(map[string]string)
			}
			incoming.metadata[key] = suffix
		}
	}
	if incoming.values == nil {
		return ctx
	}
	return context.WithValue(ctx, fieldsKey{}, incoming)
}

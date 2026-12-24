package mtel

import (
	"context"
	"maps"
	"net/url"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	maxBytes   = 8192
	maxMembers = 64
)

type Propagator struct {
	keys []string
}

func Baggage(keys ...string) Propagator {
	selected := make([]string, 0, len(keys))
	for _, k := range keys {
		switch k {
		case "", "trace_id", "span_id", "trace_flags":
			continue
		}
		if strings.IndexFunc(k, func(r rune) bool {
			return r <= 32 || r >= 127 || strings.ContainsRune("()<>@,;:\\\"/[]?={}", r)
		}) < 0 {
			selected = append(selected, k)
		}
	}
	slices.Sort(selected)
	return Propagator{slices.Compact(selected)}
}

func (p Propagator) Inject(ctx context.Context, existing []string) string {
	values := fields(ctx)
	if len(values) == 0 || len(p.keys) == 0 {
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
	for _, k := range p.keys {
		v, ok := values[k]
		if !ok || seen[k] || len(v)+len(k)+1 > maxBytes-size || !utf8.ValidString(v) {
			continue
		}
		v = url.PathEscape(v)
		member := k + "=" + v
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
	if len(p.keys) == 0 || len(headers) == 0 {
		return ctx
	}
	size, n := 0, 0
	local := fields(ctx)
	var incoming map[string]string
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
			pair, _, _ := strings.Cut(member, ";")
			key, value, ok := strings.Cut(pair, "=")
			key = strings.TrimSpace(key)
			if !ok || !slices.Contains(p.keys, key) {
				continue
			}
			if _, ok := local[key]; ok {
				continue
			}
			decoded, err := url.PathUnescape(strings.TrimSpace(value))
			if err != nil || !utf8.ValidString(decoded) {
				continue
			}
			if incoming == nil {
				incoming = make(map[string]string, len(local)+1)
				maps.Copy(incoming, local)
			}
			incoming[key] = decoded
		}
	}
	if incoming == nil {
		return ctx
	}
	return context.WithValue(ctx, fieldsKey{}, incoming)
}

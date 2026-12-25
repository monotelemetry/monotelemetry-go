package mtel

import (
	"context"
	"maps"
	"net/url"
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
	noTrace bool
}

func validKey(key string) bool {
	switch key {
	case "", "trace_id", "span_id", "trace_flags", "traceId", "spanId", "traceFlags":
		return false
	}
	return !strings.EqualFold(key, "traceparent") && !strings.EqualFold(key, "tracestate") && strings.IndexFunc(key, func(r rune) bool {
		return r <= 32 || r >= 127 || strings.ContainsRune("()<>@,;:\\\"/[]?={}", r)
	}) < 0
}

func (p Propagator) Inject(ctx context.Context, existing []string) string {
	values := fields(ctx)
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
	if len(headers) == 0 {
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
			key = strings.Trim(key, " \t")
			if !ok || !validKey(key) {
				continue
			}
			if _, ok := local[key]; ok {
				continue
			}
			decoded, err := url.PathUnescape(strings.Trim(value, " \t"))
			if err != nil {
				continue
			}
			if !utf8.ValidString(decoded) {
				decoded, err = unicode.UTF8.NewDecoder().String(decoded)
				if err != nil {
					continue
				}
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

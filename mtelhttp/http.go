// Package mtelhttp propagates context on trusted HTTP routes and clients.
package mtelhttp

import (
	"net/http"
	"net/url"
	"slices"
	"strings"

	"go.monotelemetry.io/mtel/propagation"
)

func canonicalRequest(r *http.Request) *http.Request {
	var aliases []string
	for key := range r.Header {
		name := http.CanonicalHeaderKey(key)
		if name != key && (name == "Baggage" || name == "Traceparent" || name == "Tracestate") {
			aliases = append(aliases, key)
		}
	}
	if len(aliases) == 0 {
		return r
	}
	r = r.Clone(r.Context())
	slices.Sort(aliases)
	for _, key := range aliases {
		name := http.CanonicalHeaderKey(key)
		r.Header[name] = append(r.Header[name], r.Header[key]...)
		delete(r.Header, key)
	}
	return r
}

// Handler extracts Baggage and Trace Context before calling next with the derived request context.
func Handler(next http.Handler, options ...propagation.Option) http.Handler {
	baggage := !slices.Contains(options, propagation.WithoutBaggage)
	trace := !slices.Contains(options, propagation.WithoutTraceContext)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers := canonicalRequest(r).Header
		ctx := r.Context()
		if baggage {
			ctx = propagation.Extract(ctx, headers.Values("Baggage"))
		}
		if trace {
			ctx = propagation.ExtractTrace(ctx, headers.Values("Traceparent"), headers.Values("Tracestate"))
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

type transport struct {
	base           http.RoundTripper
	baggage, trace bool
}

// Transport injects request context into outgoing headers. A nil base uses http.DefaultTransport.
// After a cross-origin redirect, Transport removes baggage, traceparent and tracestate
// before calling the base transport on every remaining hop, even back to the original origin.
// Disabling either protocol skips injection but leaves this redirect rule in effect.
func Transport(base http.RoundTripper, options ...propagation.Option) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return transport{base: base, baggage: !slices.Contains(options, propagation.WithoutBaggage), trace: !slices.Contains(options, propagation.WithoutTraceContext)}
}

func port(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if strings.EqualFold(u.Scheme, "https") {
		return "443"
	}
	return "80"
}

func (t transport) RoundTrip(r *http.Request) (*http.Response, error) {
	for prev := r; prev.Response != nil; {
		prev = prev.Response.Request
		if prev == nil || !strings.EqualFold(prev.URL.Scheme, r.URL.Scheme) || !strings.EqualFold(prev.URL.Hostname(), r.URL.Hostname()) || port(prev.URL) != port(r.URL) {
			r = r.Clone(r.Context())
			for name := range r.Header {
				if strings.EqualFold(name, "Baggage") || strings.EqualFold(name, "Traceparent") || strings.EqualFold(name, "Tracestate") {
					delete(r.Header, name)
				}
			}
			return t.base.RoundTrip(r)
		}
	}
	original := r
	r = canonicalRequest(r)
	var value string
	if t.baggage {
		value = propagation.Inject(r.Context(), r.Header.Values("Baggage"))
	}
	var parent, state string
	if t.trace && len(r.Header.Values("Traceparent")) == 0 && len(r.Header.Values("Tracestate")) == 0 {
		parent, state = propagation.InjectTrace(r.Context())
	}
	if value != "" || parent != "" {
		if r == original {
			r = r.Clone(r.Context())
		}
		if r.Header == nil {
			r.Header = make(http.Header)
		}
		if value != "" {
			r.Header.Set("Baggage", value)
		}
		if parent != "" {
			r.Header.Set("Traceparent", parent)
		}
		if state != "" {
			r.Header.Set("Tracestate", state)
		}
	}
	return t.base.RoundTrip(r)
}

package mtelhttp

import (
	"net/http"
	"net/url"
	"strings"

	"github.com/monotelemetry/monotelemetry-go"
)

func Handler(next http.Handler, options ...mtel.Propagator) http.Handler {
	p := propagation(options)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := p.Extract(r.Context(), r.Header.Values("Baggage"))
		ctx = p.ExtractTrace(ctx, r.Header.Values("Traceparent"), r.Header.Values("Tracestate"))
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

type transport struct {
	base http.RoundTripper
	p    mtel.Propagator
}

func Transport(base http.RoundTripper, options ...mtel.Propagator) http.RoundTripper {
	p := propagation(options)
	if base == nil {
		base = http.DefaultTransport
	}
	return transport{base, p}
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
	value := t.p.Inject(r.Context(), r.Header.Values("Baggage"))
	var parent, state string
	if len(r.Header.Values("Traceparent")) == 0 && len(r.Header.Values("Tracestate")) == 0 {
		parent, state = t.p.InjectTrace(r.Context())
	}
	if value != "" || parent != "" {
		r = r.Clone(r.Context())
		if value != "" {
			r.Header.Add("Baggage", value)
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

func propagation(options []mtel.Propagator) mtel.Propagator {
	if len(options) == 0 {
		return mtel.Propagation()
	}
	if len(options) > 1 {
		panic("expected at most one propagator")
	}
	return options[0]
}

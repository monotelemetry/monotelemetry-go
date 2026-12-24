package mtelhttp

import (
	"net/http"
	"strings"

	"github.com/monotelemetry/monotelemetry-go"
)

func Handler(next http.Handler, p mtel.Propagator) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := p.Extract(r.Context(), r.Header.Values("Baggage"))
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

type transport struct {
	base http.RoundTripper
	p    mtel.Propagator
}

func Transport(base http.RoundTripper, p mtel.Propagator) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return transport{base, p}
}

func (t transport) RoundTrip(r *http.Request) (*http.Response, error) {
	for prev := r; prev.Response != nil; {
		prev = prev.Response.Request
		if prev == nil || prev.URL.Host != r.URL.Host || prev.URL.Scheme != r.URL.Scheme {
			r = r.Clone(r.Context())
			for name := range r.Header {
				if strings.EqualFold(name, "Baggage") {
					delete(r.Header, name)
				}
			}
			return t.base.RoundTrip(r)
		}
	}
	if value := t.p.Inject(r.Context(), r.Header.Values("Baggage")); value != "" {
		r = r.Clone(r.Context())
		r.Header.Add("Baggage", value)
	}
	return t.base.RoundTrip(r)
}

package mtel_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/mtelgrpc"
	"github.com/monotelemetry/monotelemetry-go/mtelhttp"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"
)

const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func TestTraceRelay(t *testing.T) {
	const state = "a=one,b=two"
	incoming := httptest.NewRequest("GET", "/internal", nil)
	incoming.Header.Set("Traceparent", parent)
	incoming.Header.Set("Tracestate", state)
	incoming.Header.Set("Baggage", "post_id=P42,trace_id=fake,traceparent=fake,tracestate=fake,user_id=U8")
	incoming = incoming.WithContext(mtel.With(incoming.Context(), "user_id", "U7"))
	mtelhttp.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx := mtelgrpc.NewClientHandler().TagRPC(r.Context(), nil)
		md, _ := metadata.FromOutgoingContext(ctx)
		if got := md.Get("traceparent"); len(got) != 1 || got[0] != parent {
			t.Fatalf("parent: %q", got)
		}
		if got := md.Get("tracestate"); len(got) != 1 || got[0] != state {
			t.Fatalf("state: %q", got)
		}
		ctx = mtelgrpc.NewServerHandler().TagRPC(metadata.NewIncomingContext(t.Context(), md), nil)
		var plain, output mtel.Record
		emitter := mtel.New(nil, mtel.MultiSink(
			mtel.SinkFunc(func(_ context.Context, r mtel.Record) error { plain = r; return nil }),
			mtel.TraceIdSink(mtel.SinkFunc(func(_ context.Context, r mtel.Record) error { output = r; return nil })),
		))
		if err := emitter.Event(ctx, "comment.posted", nil); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(plain.Context, map[string]string{"post_id": "P42", "user_id": "U7"}) {
			t.Fatalf("plain: %v", plain.Context)
		}
		if len(output.Context) != 3 || output.Context["trace_id"] != parent[3:35] {
			t.Fatalf("with trace: %v", output.Context)
		}
		if _, ok := mtel.Get(ctx, "trace_id"); ok {
			t.Fatal("trace stored in baggage")
		}
		span := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
		active := trace.ContextWithSpanContext(ctx, span)
		if err := emitter.Event(active, "comment.indexed", nil); err != nil || output.Context["trace_id"] != span.TraceID().String() {
			t.Fatalf("active: %v %v", err, output)
		}
		if p, _ := mtel.Propagation().InjectTrace(active); p != "" {
			t.Error("overrode active span")
		}
		if err := emitter.Event(mtel.With(ctx, "trace_id", "own"), "comment.hidden", nil); err != nil || output.Context["trace_id"] != "own" {
			t.Fatal("overrode explicit trace")
		}
	})).ServeHTTP(httptest.NewRecorder(), incoming)
}

func TestInvalidTracePair(t *testing.T) {
	p := mtel.Propagation()
	for _, parents := range [][]string{{parent, parent}, {"00-00000000000000000000000000000000-00f067aa0ba902b7-01"}, {parent + "-extra"}, {""}, nil} {
		ctx := p.ExtractTrace(t.Context(), parents, []string{"vendor=value"})
		if a, b := p.InjectTrace(ctx); a != "" || b != "" {
			t.Fatalf("invalid pair forwarded: %q %q", a, b)
		}
	}
	ctx := p.ExtractTrace(t.Context(), []string{parent}, []string{"invalid"})
	if a, b := p.InjectTrace(ctx); a != parent || b != "" {
		t.Fatalf("parent lost: %q %q", a, b)
	}
}

func TestTraceRelayPreservesFutureVersionAndValidState(t *testing.T) {
	const future = "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-03-extension"
	p := mtel.Propagation()
	for _, c := range []struct{ state, want string }{
		{"a=one, ,1@vendor=two", "a=one, ,1@vendor=two"},
		{"a =one", ""},
		{"a=one,a=two", ""},
		{"a=one\n", ""},
	} {
		ctx := p.ExtractTrace(t.Context(), []string{future}, []string{c.state})
		if parent, state := p.InjectTrace(ctx); parent != future || state != c.want {
			t.Errorf("got parent %q and state %q for %q", parent, state, c.state)
		}
	}
}

func TestCombinedHeaderLimitsAndInvalidEncoding(t *testing.T) {
	p := mtel.Propagation()
	var members []string
	for i := range 64 {
		members = append(members, fmt.Sprintf("k%d=%s", i, strings.Repeat("x", 20)))
	}
	full := strings.Join(members, ",")
	ctx := p.Extract(t.Context(), []string{full})
	if _, ok := mtel.Get(ctx, "k63"); !ok {
		t.Fatal("lost the last member")
	}
	ctx = p.Extract(t.Context(), []string{full, "more=1"})
	if _, ok := mtel.Get(ctx, "k0"); ok {
		t.Fatal("accepted an oversized header")
	}
	ctx = p.Extract(t.Context(), []string{"valid=1,bad=%ZZ,utf=%FF%FF_%F0%9F%8E"})
	if _, ok := mtel.Get(ctx, "bad"); ok {
		t.Fatal("accepted invalid percent escape")
	}
	if value, ok := mtel.Get(ctx, "utf"); !ok || value != "\uFFFD\uFFFD_\uFFFD" {
		t.Errorf("invalid UTF-8 decoded as %q", value)
	}
	state := "," + strings.Join(members[:32], ",")
	ctx = p.ExtractTrace(t.Context(), []string{parent}, []string{state})
	if _, got := p.InjectTrace(ctx); got != state {
		t.Fatalf("lost valid tracestate: %q", got)
	}
}

func TestTraceOptOutPreservesBaggage(t *testing.T) {
	p := mtel.Propagation().WithTraceContext(false)
	ctx := p.ExtractTrace(t.Context(), []string{parent}, []string{"a=one"})
	if a, b := mtel.Propagation().InjectTrace(ctx); a != "" || b != "" {
		t.Fatal(a, b)
	}
	ctx = mtel.Propagation().ExtractTrace(ctx, []string{parent}, []string{"a=one"})
	ctx = p.Extract(ctx, []string{"post_id=P42,user_id=U7"})
	if a, b := p.InjectTrace(ctx); a != "" || b != "" || p.Inject(ctx, nil) != "post_id=P42,user_id=U7" {
		t.Fatal("trace toggle changed baggage")
	}
	if a, b := p.WithTraceContext(true).InjectTrace(ctx); a != parent || b != "a=one" {
		t.Fatal(a, b)
	}
}

func TestRedirectChain(t *testing.T) {
	var original *httptest.Server
	possibleLeak := func(r *http.Request) {
		for _, key := range []string{"Baggage", "Traceparent", "Tracestate"} {
			if r.Header.Get(key) != "" {
				t.Errorf("header %s sent to %s", key, r.URL.Path)
			}
		}
	}
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		possibleLeak(r)
		http.Redirect(w, r, original.URL+"/back", http.StatusFound)
	}))
	defer other.Close()
	original = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/":
			http.Redirect(w, r, "/local", http.StatusFound)
		case "/local":
			if r.Header.Get("Traceparent") != parent || r.Header.Get("Tracestate") != "a=one" || r.Header.Get("Baggage") != "post_id=P42" {
				t.Error("same origin lost headers", r.Header)
			}
			http.Redirect(w, r, other.URL+"/external", http.StatusFound)
		case "/back":
			possibleLeak(r)
		}
	}))
	defer original.Close()
	ctx := mtel.With(t.Context(), "post_id", "P42")
	ctx = mtel.Propagation().ExtractTrace(ctx, []string{parent}, []string{"a=one"})
	client := &http.Client{Transport: mtelhttp.Transport(nil)}
	req, err := http.NewRequestWithContext(ctx, "GET", original.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.Request.URL.Path != "/back" {
		t.Fatal(res.Request.URL)
	}
}

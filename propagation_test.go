package mtel_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/mtelgrpc"
	"go.monotelemetry.io/mtel/mtelhttp"
	"go.monotelemetry.io/mtel/opentelemetry"
	"go.monotelemetry.io/mtel/propagation"
	"go.monotelemetry.io/mtel/tracecontext"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"
)

const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func TestTraceRelay(t *testing.T) {
	const state = "a=one,b=two"
	incoming := httptest.NewRequest("GET", "/internal", nil)
	incoming.Header.Set("Traceparent", parent)
	incoming.Header.Set("Tracestate", state)
	incoming.Header.Set("Baggage", "post_id=P42;origin=edge;flag,user_id=U8;remote")
	incoming = incoming.WithContext(mtel.With(incoming.Context(), "user_id", "U7"))
	mtelhttp.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx := mtelgrpc.NewClientHandler().TagRPC(r.Context(), nil)
		md, _ := metadata.FromOutgoingContext(ctx)
		if got := md.Get("baggage"); len(got) != 1 || got[0] != "post_id=P42;origin=edge;flag,user_id=U7" {
			t.Fatalf("baggage: %q", got)
		}
		if got := md.Get("traceparent"); len(got) != 1 || got[0] != parent {
			t.Fatalf("parent: %q", got)
		}
		if got := md.Get("tracestate"); len(got) != 1 || got[0] != state {
			t.Fatalf("state: %q", got)
		}
		ctx = mtelgrpc.NewServerHandler().TagRPC(metadata.NewIncomingContext(t.Context(), md), nil)
		var plain, output mtel.Record
		emitter := mtel.New(nil, mtel.MultiSink(
			mtel.SinkFunc(func(_ context.Context, r mtel.Record) { plain = r }),
			tracecontext.TraceIDSink(mtel.SinkFunc(func(_ context.Context, r mtel.Record) { output = r })),
		))
		emitter.Event(ctx, "comment.posted", nil)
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
		emitter.Event(active, "comment.indexed", nil)
		if output.Context["trace_id"] != parent[3:35] {
			t.Fatalf("active: %v", output)
		}
		if p, s := propagation.InjectTrace(active); p != parent || s != state {
			t.Error("active span changed forwarded headers")
		}
		emitter.Event(mtel.With(ctx, "trace_id", "own"), "comment.hidden", nil)
		if output.Context["trace_id"] != "own" {
			t.Fatal("overrode explicit trace")
		}
	})).ServeHTTP(httptest.NewRecorder(), incoming)
}

func TestTraceFieldsInBaggageAreIndependent(t *testing.T) {
	const fields = "spanId=app,trace_id=custom;flag,traceparent=local,tracestate=opaque"
	ctx := propagation.Extract(t.Context(), []string{fields})
	ctx = propagation.ExtractTrace(ctx, []string{parent}, []string{"vendor=one"})
	if got := propagation.Inject(ctx, nil); got != fields {
		t.Fatalf("baggage: %q", got)
	}
	if a, b := propagation.InjectTrace(ctx); a != parent || b != "vendor=one" {
		t.Fatalf("trace: %q %q", a, b)
	}
	if got, ok := mtel.Get(ctx, "trace_id"); !ok || got != "custom" {
		t.Fatalf("trace_id: %q", got)
	}
}

func TestInvalidTracePair(t *testing.T) {
	for _, parents := range [][]string{{parent, parent}, {"00-00000000000000000000000000000000-00f067aa0ba902b7-01"}, {parent + "-extra"}, {""}, nil} {
		ctx := propagation.ExtractTrace(t.Context(), parents, []string{"vendor=value"})
		if a, b := propagation.InjectTrace(ctx); a != "" || b != "" {
			t.Fatalf("invalid pair forwarded: %q %q", a, b)
		}
	}
	ctx := propagation.ExtractTrace(t.Context(), []string{parent}, []string{"invalid"})
	if a, b := propagation.InjectTrace(ctx); a != parent || b != "" {
		t.Fatalf("parent lost: %q %q", a, b)
	}
}

func TestUnsupportedTraceVersionClearsInheritedTrace(t *testing.T) {
	base := propagation.ExtractTrace(t.Context(), []string{parent}, []string{"a=outer"})
	future := "01" + parent[2:]
	for _, raw := range []string{future, future + "-extension", "ff" + parent[2:]} {
		ctx := propagation.ExtractTrace(base, []string{raw}, []string{"a=inner"})
		if p, s := propagation.InjectTrace(ctx); p != "" || s != "" {
			t.Fatalf("forwarded unsupported trace: %q %q", p, s)
		}
	}
}

func TestTraceRelayPreservesValidState(t *testing.T) {
	for _, c := range []struct{ state, want string }{
		{"a=one, ,1@vendor=two", "a=one, ,1@vendor=two"},
		{"a =one", ""},
		{"a=one,a=two", ""},
		{"a=one\n", ""},
	} {
		ctx := propagation.ExtractTrace(t.Context(), []string{parent}, []string{c.state})
		if got, state := propagation.InjectTrace(ctx); got != parent || state != c.want {
			t.Errorf("got parent %q and state %q for %q", got, state, c.state)
		}
	}
}

func TestInjectBaggageRequiresRoomForAllMissingMembers(t *testing.T) {
	ctx := mtel.With(mtel.With(t.Context(), "a", "1"), "b", "=")
	var members []string
	for i := range 63 {
		members = append(members, fmt.Sprintf("k%d=x", i))
	}
	if propagation.Inject(ctx, members) != "" {
		t.Fatal("partially injected into 63 existing members")
	}
	members[0] = "a=;origin=edge"
	full := propagation.Inject(ctx, members)
	if full != strings.Join(members, ",")+",b=%3D" || propagation.Inject(ctx, []string{full}) != "" {
		t.Fatal("expected only the missing member to fill the last slot")
	}

	const suffix = ",a=1,b=%3D"
	existing := "x=" + strings.Repeat("z", 8192-2-len(suffix))
	if propagation.Inject(ctx, []string{existing}) != existing+suffix {
		t.Fatal("rejected an exact fit")
	}
	if propagation.Inject(ctx, []string{existing + "z"}) != "" {
		t.Fatal("partially injected past the encoded byte limit")
	}
	if propagation.Inject(mtel.With(ctx, "c", strings.Repeat("x", 8193)), nil) != "" {
		t.Fatal("sent a partial header without existing baggage")
	}
}

func TestCombinedHeaderLimitsAndInvalidEncoding(t *testing.T) {
	var members []string
	for i := range 64 {
		members = append(members, fmt.Sprintf("k%d=%s", i, strings.Repeat("x", 20)))
	}
	full := strings.Join(members, ",")
	ctx := propagation.Extract(t.Context(), []string{full})
	if _, ok := mtel.Get(ctx, "k63"); !ok {
		t.Fatal("lost the last member")
	}
	ctx = propagation.Extract(t.Context(), []string{full, "more=1"})
	if _, ok := mtel.Get(ctx, "k0"); ok {
		t.Fatal("accepted an oversized header")
	}
	ctx = propagation.Extract(t.Context(), []string{"valid=1,bad=%ZZ,utf=%FF%FF_%F0%9F%8E"})
	if _, ok := mtel.Get(ctx, "bad"); ok {
		t.Fatal("accepted invalid percent escape")
	}
	if value, ok := mtel.Get(ctx, "utf"); !ok || value != "\uFFFD\uFFFD_\uFFFD" {
		t.Errorf("invalid UTF-8 decoded as %q", value)
	}
	state := "," + strings.Join(members[:32], ",")
	ctx = propagation.ExtractTrace(t.Context(), []string{parent}, []string{state})
	if _, got := propagation.InjectTrace(ctx); got != state {
		t.Fatalf("lost valid tracestate: %q", got)
	}
}

func TestTraceIDSinkOrder(t *testing.T) {
	ctx := propagation.ExtractTrace(t.Context(), []string{parent}, nil)
	span := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
	both := trace.ContextWithSpanContext(ctx, span)
	var a, b, plain mtel.Record
	app := mtel.New(nil, mtel.MultiSink(
		tracecontext.TraceIDSink(opentelemetry.SpanContextSink(mtel.SinkFunc(func(_ context.Context, r mtel.Record) { a = r }))),
		opentelemetry.SpanContextSink(tracecontext.TraceIDSink(mtel.SinkFunc(func(_ context.Context, r mtel.Record) { b = r }))),
		mtel.SinkFunc(func(_ context.Context, r mtel.Record) { plain = r }),
	))
	app.Event(both, "job.started", nil)
	if !reflect.DeepEqual(a.Context, map[string]string{"trace_id": parent[3:35]}) ||
		!reflect.DeepEqual(b.Context, map[string]string{"trace_id": span.TraceID().String(), "span_id": span.SpanID().String()}) ||
		len(plain.Context) != 0 {
		t.Fatal(a, b, plain)
	}
	app.Event(mtel.With(both, "trace_id", ""), "job.ended", nil)
	for _, r := range []mtel.Record{a, b, plain} {
		if !reflect.DeepEqual(r.Context, map[string]string{"trace_id": ""}) {
			t.Fatal(r)
		}
	}
	app.Event(mtel.With(both, "span_id", "other"), "job.conflicting", nil)
	for _, r := range []mtel.Record{a, b} {
		if !reflect.DeepEqual(r.Context, map[string]string{"span_id": "other"}) {
			t.Fatal(r)
		}
	}
	app.Event(mtel.With(both, "span_id", span.SpanID().String()), "job.matching", nil)
	for _, r := range []mtel.Record{a, b} {
		if !reflect.DeepEqual(r.Context, map[string]string{"trace_id": span.TraceID().String(), "span_id": span.SpanID().String()}) {
			t.Fatal(r)
		}
	}
}

func TestMergeRepeatedBaggage(t *testing.T) {
	ctx := mtel.With(mtel.With(t.Context(), "tenant", "local"), "user", "U7")
	ctx = metadata.AppendToOutgoingContext(ctx, "baggage", "lib=otel;flag", "baggage", "tenant=", "other", "value")
	handler := mtelgrpc.NewClientHandler()
	merged := handler.TagRPC(handler.TagRPC(ctx, nil), nil)
	md, _ := metadata.FromOutgoingContext(merged)
	if got := md.Get("baggage"); len(got) != 1 || got[0] != "lib=otel;flag,tenant=,user=U7" || md.Get("other")[0] != "value" {
		t.Fatal(md)
	}
	orig, _ := metadata.FromOutgoingContext(ctx)
	if len(orig.Get("baggage")) != 2 {
		t.Fatal(orig)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Values("Baggage"); len(got) != 1 || got[0] != "lib=otel;flag,tenant=,user=U7" {
			t.Errorf("baggage: %v", got)
		}
	}))
	defer server.Close()
	req, err := http.NewRequestWithContext(ctx, "GET", server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header["Baggage"] = orig.Get("baggage")
	resp, err := mtelhttp.Transport(nil).RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(req.Header.Values("Baggage")) != 2 {
		t.Fatal(req.Header)
	}
}

func TestHTTPPropagationPreservesMixedCaseHeaders(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Values("Baggage")
		if len(got) != 1 || got[0] != "lib=otel,tenant=;flag,user=U7" {
			t.Errorf("baggage: %v", got)
		}
		if len(r.Header.Values("Traceparent")) != 0 || r.Header.Get("Tracestate") != "app=own" {
			t.Errorf("unexpected trace context: %v", r.Header)
		}
	}))
	defer server.Close()
	incoming := httptest.NewRequest("GET", "/", nil)
	incoming.Header = http.Header{"baggage": {"tenant=local,user=U7"}, "TRACEPARENT": {parent}}
	mtelhttp.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if got, _ := propagation.InjectTrace(r.Context()); got != parent {
			t.Fatalf("missing incoming parent: %q", got)
		}
		req, err := http.NewRequestWithContext(r.Context(), "GET", server.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header = http.Header{"Baggage": {"lib=otel"}, "bAgGaGe": {"tenant=;flag"}, "TRACEstate": {"app=own"}}
		original := req.Header.Clone()
		resp, err := mtelhttp.Transport(nil).RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if !reflect.DeepEqual(original, req.Header) {
			t.Fatalf("modified original headers: %v", req.Header)
		}
	})).ServeHTTP(httptest.NewRecorder(), incoming)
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
	ctx = propagation.ExtractTrace(ctx, []string{parent}, []string{"a=one"})
	for _, tc := range []struct {
		name    string
		options []propagation.Option
		headers http.Header
	}{
		{"injected", nil, nil},
		{"external trace", []propagation.Option{propagation.WithoutTraceContext}, http.Header{
			"Traceparent": {parent},
			"Tracestate":  {"a=one"},
		}},
		{"external baggage", []propagation.Option{propagation.WithoutBaggage}, http.Header{
			"Baggage": {"post_id=P42"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &http.Client{Transport: mtelhttp.Transport(nil, tc.options...)}
			req, err := http.NewRequestWithContext(ctx, "GET", original.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header = tc.headers.Clone()
			res, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			res.Body.Close()
			if res.Request.URL.Path != "/back" {
				t.Fatal(res.Request.URL)
			}
		})
	}
}

func TestBaggagePropertiesFollowInheritedFieldsOnly(t *testing.T) {
	const header = "post_id=P42;origin=edge;flag;tag=a%3Bb;tag=,user_id=U7;vendor=a=b"
	ctx := propagation.Extract(t.Context(), []string{header})
	var received mtel.Record
	emitter := mtel.New(nil, mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		received = r
	}))
	emitter.Event(ctx, "comment.posted", nil)
	if !reflect.DeepEqual(received.Context, map[string]string{"post_id": "P42", "user_id": "U7"}) {
		t.Fatalf("wire metadata in the record: %v", received.Context)
	}
	for _, value := range []string{"P42", "P43"} {
		child := mtel.With(ctx, "post_id", value)
		if got := propagation.Inject(child, nil); got != "post_id="+value+",user_id=U7;vendor=a=b" {
			t.Fatalf("override: %s", got)
		}
	}
	nested := propagation.Extract(ctx, []string{"post_id=P9;other,extra=1;flag"})
	if got := propagation.Inject(nested, nil); got != "extra=1;flag,"+header {
		t.Fatal(got)
	}
	if got := propagation.Inject(ctx, []string{"post_id=explicit;manual"}); got != "post_id=explicit;manual,user_id=U7;vendor=a=b" {
		t.Fatal(got)
	}
	if got := propagation.Inject(ctx, nil); got != header {
		t.Fatalf("parent mutated: %s", got)
	}
}

func TestBaggagePropertyValidationAndBudget(t *testing.T) {
	ctx := propagation.Extract(t.Context(), []string{"a=1;old,b=2; flag ; k = v ,c=3;bad name,d=4;q=%ZZ,e=5;x=bad\nvalue", "a=2,b=3;"})
	if got := propagation.Inject(ctx, nil); got != "a=2,b=2;flag;k=v" {
		t.Fatal(got)
	}
	raw := "a=1;v=" + strings.Repeat("x", 8192-6)
	ctx = propagation.Extract(t.Context(), []string{raw})
	if got := propagation.Inject(ctx, nil); got != raw {
		t.Fatal("missing exact-limit baggage")
	}
	if got := propagation.Inject(ctx, []string{"b=2"}); got != "" {
		t.Fatal("exceeded budget")
	}
	if got := propagation.Inject(propagation.Extract(t.Context(), []string{raw + "x"}), nil); got != "" {
		t.Fatal("accepted oversized baggage")
	}
}

func TestProtocolsCanBeDisabledIndependently(t *testing.T) {
	req := httptest.NewRequest("GET", "/internal", nil)
	req.Header.Set("Baggage", "file_id=F42")
	req.Header.Set("Traceparent", parent)
	mtelhttp.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if id, _ := mtel.Get(r.Context(), "file_id"); id != "F42" {
			t.Fatal(id)
		}
		if p, _ := propagation.InjectTrace(r.Context()); p != "" {
			t.Fatal(p)
		}
	}), propagation.WithoutTraceContext).ServeHTTP(httptest.NewRecorder(), req)
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("baggage", "file_id=F42", "traceparent", parent))
	ctx = mtelgrpc.NewServerHandler(propagation.WithoutBaggage).TagRPC(ctx, nil)
	if _, ok := mtel.Get(ctx, "file_id"); ok {
		t.Fatal("unexpected baggage")
	}
	if p, _ := propagation.InjectTrace(ctx); p != parent {
		t.Fatal(p)
	}
	ctx = mtelgrpc.NewClientHandler(propagation.WithoutTraceContext).TagRPC(ctx, nil)
	md, _ := metadata.FromOutgoingContext(ctx)
	if len(md.Get("traceparent")) != 0 {
		t.Fatal(md)
	}
}

func TestInvalidMembersDoNotMaskLocalValues(t *testing.T) {
	ctx := mtel.With(t.Context(), "id", "local")
	for _, invalid := range []string{"id", "id=%ZZ", "id=bad;=unknown"} {
		got := propagation.Inject(ctx, []string{invalid})
		if got != invalid+",id=local" || propagation.Inject(ctx, []string{got}) != "" {
			t.Fatal(got)
		}
	}
}

func TestTraceIDSinkLeavesUnlinkedSpanSummariesAlone(t *testing.T) {
	ctx := propagation.ExtractTrace(t.Context(), []string{parent}, nil)
	var records []mtel.Record
	sink := tracecontext.TraceIDSink(mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		records = append(records, r)
	}))
	app := mtel.New(nil, sink)
	app.Event(ctx, "span", mtel.Fields{"span_name": "read", "kind": "internal"})
	app.Event(ctx, "span", nil)
	if len(records) != 2 || len(records[0].Context) != 0 || records[1].Context["trace_id"] != parent[3:35] {
		t.Fatal(records)
	}
}

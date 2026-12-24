package mteltrace

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

type spanKey struct {
	traceID trace.TraceID
	spanID  trace.SpanID
}

type processor struct {
	emitter *mtel.Emitter
	active  sync.Map
	failure atomic.Pointer[error]
}

func NewProcessor(e *mtel.Emitter) sdktrace.SpanProcessor { return &processor{emitter: e} }

func (p *processor) OnStart(parent context.Context, s sdktrace.ReadWriteSpan) {
	if parent.Value(bridge.Suppress{}) != nil {
		return
	}
	sc := s.SpanContext()
	ctx := trace.ContextWithSpanContext(context.Background(), sc)
	ctx = context.WithValue(ctx, bridge.FieldsKey{}, parent.Value(bridge.FieldsKey{}))
	if _, ok := mtel.Get(ctx, "trace_id"); !ok {
		ctx = mtel.With(ctx, "trace_id", sc.TraceID().String())
	}
	if _, ok := mtel.Get(ctx, "span_id"); !ok {
		ctx = mtel.With(ctx, "span_id", sc.SpanID().String())
	}
	p.active.Store(spanKey{sc.TraceID(), sc.SpanID()}, ctx)
	p.emit(ctx, mtel.Record{Time: s.StartTime(), Name: "span.started", Body: spanFields(s), Source: source(s, s.Attributes())})
}

func (p *processor) OnEnd(s sdktrace.ReadOnlySpan) {
	sc := s.SpanContext()
	stored, ok := p.active.LoadAndDelete(spanKey{sc.TraceID(), sc.SpanID()})
	if !ok {
		return
	}
	ctx := stored.(context.Context)
	for _, event := range s.Events() {
		p.emit(ctx, mtel.Record{Time: event.Time, Name: event.Name, Body: attributes(event.Attributes), Source: source(s, event.Attributes)})
	}
	body := spanFields(s)
	status := s.Status()
	body["status"] = strings.ToLower(status.Code.String())
	if status.Description != "" {
		body["status_message"] = status.Description
	}
	attrs := s.Attributes()
	body["attributes"] = attributes(attrs)
	var links []mtel.Fields
	for _, link := range s.Links() {
		sc := link.SpanContext
		links = append(links, mtel.Fields{"trace_id": sc.TraceID().String(), "span_id": sc.SpanID().String(), "attributes": attributes(link.Attributes)})
	}
	if len(links) > 0 {
		body["links"] = links
	}
	p.emit(ctx, mtel.Record{Time: s.EndTime(), Name: "span.ended", Body: body, Source: source(s, attrs)})
}

func spanFields(s sdktrace.ReadOnlySpan) mtel.Fields {
	body := mtel.Fields{"span_name": s.Name(), "kind": s.SpanKind().String()}
	if parent := s.Parent(); parent.IsValid() {
		body["parent_span_id"] = parent.SpanID().String()
	}
	return body
}

func attributes(attrs []attribute.KeyValue) mtel.Fields {
	body := make(mtel.Fields, len(attrs))
	for _, a := range attrs {
		body[string(a.Key)] = a.Value.AsInterface()
	}
	return body
}

func source(s sdktrace.ReadOnlySpan, attrs []attribute.KeyValue) map[string]string {
	source := map[string]string{"component": s.InstrumentationScope().Name}
	var file string
	var line int64
	for _, a := range attrs {
		switch a.Key {
		case "code.file.path":
			file = a.Value.AsString()
		case "code.line.number":
			line = a.Value.AsInt64()
		}
	}
	if file != "" && line > 0 {
		source["location"] = fmt.Sprintf("%s:%d", file, line)
	}
	return source
}

func (p *processor) emit(ctx context.Context, r mtel.Record) {
	if err := p.emitter.Capture(ctx, r); err != nil {
		p.failure.CompareAndSwap(nil, &err)
	}
}

func (p *processor) ForceFlush(context.Context) error {
	if err := p.failure.Swap(nil); err != nil {
		return *err
	}
	return nil
}

func (p *processor) Shutdown(ctx context.Context) error {
	p.active.Clear()
	return p.ForceFlush(ctx)
}

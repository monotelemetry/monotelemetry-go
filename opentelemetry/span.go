package opentelemetry

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/monotelemetry/monotelemetry-go"
	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
	_ "github.com/monotelemetry/monotelemetry-go/opentelemetry/tracecontext"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

type spanKey struct {
	traceID trace.TraceID
	spanID  trace.SpanID
}

type started struct {
	ctx    context.Context
	record mtel.Record
}

type processor struct {
	emitter *mtel.Emitter
	active  sync.Map
	failure atomic.Pointer[error]
}

func NewSpanProcessor(e *mtel.Emitter) sdktrace.SpanProcessor { return &processor{emitter: e} }

func (p *processor) OnStart(parent context.Context, s sdktrace.ReadWriteSpan) {
	if parent.Value(bridge.Suppress{}) != nil {
		return
	}
	emitter := p.emitter
	if emitter == nil {
		emitter = mtel.EmitterFromContext(parent)
	}
	if emitter == nil {
		return
	}
	sc := s.SpanContext()
	ctx := trace.ContextWithSpanContext(context.Background(), sc)
	ctx = mtel.WithEmitter(ctx, emitter)
	ctx = context.WithValue(ctx, bridge.FieldsKey{}, parent.Value(bridge.FieldsKey{}))
	if _, ok := mtel.Get(ctx, "trace_id"); !ok {
		ctx = mtel.With(ctx, "trace_id", sc.TraceID().String())
	}
	if _, ok := mtel.Get(ctx, "span_id"); !ok {
		ctx = mtel.With(ctx, "span_id", sc.SpanID().String())
	}
	scope := s.InstrumentationScope()
	resource := s.Resource()
	ctx = context.WithValue(ctx, bridge.SpanKey{}, bridge.Span{
		Scope: scope.Name, Version: scope.Version, ScopeSchema: scope.SchemaURL,
		ScopeAttributes: fromAttributes(scope.Attributes.ToSlice()),
		Resource:        fromAttributes(resource.Attributes()), ResourceSchema: resource.SchemaURL(),
	})
	attrs := s.Attributes()
	body := spanFields(s)
	if len(attrs) > 0 {
		body["attributes"] = fromAttributes(attrs)
	}
	record := mtel.Record{Time: s.StartTime(), Name: "span.started", Body: body, Source: source(s, attrs)}
	p.active.Store(spanKey{sc.TraceID(), sc.SpanID()}, started{ctx, record})
}

func (p *processor) OnEnd(s sdktrace.ReadOnlySpan) {
	sc := s.SpanContext()
	stored, ok := p.active.LoadAndDelete(spanKey{sc.TraceID(), sc.SpanID()})
	if !ok {
		return
	}
	start := stored.(started)
	ctx := start.ctx
	p.emit(ctx, start.record)
	native := ctx.Value(bridge.SpanKey{}).(bridge.Span)
	native.Event = true
	for _, event := range s.Events() {
		native.DroppedAttributes = event.DroppedAttributeCount
		p.emit(context.WithValue(ctx, bridge.SpanKey{}, native), mtel.Record{Time: event.Time, Name: event.Name, Body: fromAttributes(event.Attributes), Source: source(s, event.Attributes)})
	}
	body := spanFields(s)
	status := s.Status()
	body["status"] = strings.ToLower(status.Code.String())
	if status.Description != "" {
		body["status_message"] = status.Description
	}
	attrs := s.Attributes()
	body["attributes"] = fromAttributes(attrs)
	if n := s.DroppedAttributes(); n > 0 {
		body["dropped_attributes_count"] = n
	}
	if n := s.DroppedEvents(); n > 0 {
		body["dropped_events_count"] = n
	}
	if n := s.DroppedLinks(); n > 0 {
		body["dropped_links_count"] = n
	}
	var links []mtel.Fields
	for _, link := range s.Links() {
		sc := link.SpanContext
		data := mtel.Fields{"trace_id": sc.TraceID().String(), "span_id": sc.SpanID().String(), "attributes": fromAttributes(link.Attributes)}
		traceDetails(data, sc)
		if link.DroppedAttributeCount > 0 {
			data["dropped_attributes_count"] = link.DroppedAttributeCount
		}
		links = append(links, data)
	}
	if len(links) > 0 {
		body["links"] = links
	}
	native.Event = false
	native.DroppedAttributes = s.DroppedAttributes()
	p.emit(context.WithValue(ctx, bridge.SpanKey{}, native), mtel.Record{Time: s.EndTime(), Name: "span.ended", Body: body, Source: source(s, attrs)})
}

func spanFields(s sdktrace.ReadOnlySpan) mtel.Fields {
	body := mtel.Fields{"span_name": s.Name(), "kind": s.SpanKind().String()}
	traceDetails(body, s.SpanContext())
	if parent := s.Parent(); parent.IsValid() {
		body["parent_span_id"] = parent.SpanID().String()
		if parent.IsRemote() {
			body["parent_span_is_remote"] = true
		}
	}
	return body
}

func traceDetails(body mtel.Fields, sc trace.SpanContext) {
	body["trace_flags"] = int(sc.TraceFlags())
	if sc.IsRemote() {
		body["is_remote"] = true
	}
	if state := sc.TraceState().String(); state != "" {
		body["trace_state"] = state
	}
}

func fromAttributes(attrs []attribute.KeyValue) map[string]any {
	body := make(map[string]any, len(attrs))
	for _, a := range attrs {
		body[string(a.Key)] = attributeValue(a.Value)
	}
	return body
}

func attributeValue(v attribute.Value) any {
	switch v.Type() {
	case attribute.MAP:
		return fromAttributes(v.AsMap())
	case attribute.SLICE:
		list := v.AsSlice()
		out := make([]any, len(list))
		for i, x := range list {
			out[i] = attributeValue(x)
		}
		return out
	default:
		return v.AsInterface()
	}
}

func source(s sdktrace.ReadOnlySpan, attrs []attribute.KeyValue) mtel.Fields {
	source := mtel.Fields{"component": s.InstrumentationScope().Name}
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
	if err := mtel.EmitterFromContext(ctx).Capture(ctx, r); err != nil {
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

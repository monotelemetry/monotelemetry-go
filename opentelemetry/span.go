package opentelemetry

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/internal/baggage"
	"go.monotelemetry.io/mtel/internal/bridge"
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
	closed  atomic.Bool
}

// NewSpanProcessor records each completed span at its end time and its events at their own times.
// A nil emitter selects the emitter in the span’s start context or the process default.
// Shutting down the tracer provider stops span capture. Flush or shut down the
// emitter separately after the provider stops.
func NewSpanProcessor(e *mtel.Emitter) sdktrace.SpanProcessor {
	return &processor{emitter: e}
}

func (p *processor) OnStart(parent context.Context, s sdktrace.ReadWriteSpan) {
	if p.closed.Load() || parent.Value(bridge.Suppress{}) != nil {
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
	ctx = context.WithValue(ctx, baggage.Key{}, parent.Value(baggage.Key{}))
	p.active.Store(spanKey{sc.TraceID(), sc.SpanID()}, ctx)
}

func (p *processor) OnEnd(s sdktrace.ReadOnlySpan) {
	sc := s.SpanContext()
	stored, ok := p.active.LoadAndDelete(spanKey{sc.TraceID(), sc.SpanID()})
	if !ok {
		return
	}
	ctx := stored.(context.Context)
	emitter := mtel.EmitterFromContext(ctx)
	var fields map[string]string
	if traceID, spanID := missingSpanIDs(baggage.Fields(ctx).Values, sc); traceID != "" {
		fields = map[string]string{"trace_id": traceID, "span_id": spanID}
	}
	body := spanFields(s)
	if d := s.EndTime().Sub(s.StartTime()); d >= 0 {
		body["duration_s"] = d.Seconds()
	}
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
	ctx = context.WithValue(ctx, bridge.Generated{}, true)
	emitter.Capture(ctx, mtel.Record{
		Time: s.EndTime(), Name: "span", Body: body, Source: source(s, attrs, 0), Context: fields,
	})
	for _, event := range s.Events() {
		emitter.Capture(ctx, mtel.Record{
			Time: event.Time, Name: event.Name, Body: fromAttributes(event.Attributes), Source: source(s, event.Attributes, event.DroppedAttributeCount), Context: fields,
		})
	}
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

func source(s sdktrace.ReadOnlySpan, attrs []attribute.KeyValue, dropped int) mtel.Fields {
	scope := s.InstrumentationScope()
	source := mtel.Fields{"component": scope.Name}
	if scope.Version != "" {
		source["scope_version"] = scope.Version
	}
	if scope.SchemaURL != "" {
		source["scope_schema_url"] = scope.SchemaURL
	}
	if scope.Attributes.Len() != 0 {
		source["scope_attributes"] = fromAttributes(scope.Attributes.ToSlice())
	}
	if res := s.Resource(); res != nil {
		if res.Len() != 0 {
			source["resource"] = fromAttributes(res.Attributes())
		}
		if res.SchemaURL() != "" {
			source["resource_schema_url"] = res.SchemaURL()
		}
	}
	if dropped > 0 {
		source["dropped_attributes_count"] = dropped
	}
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
		source["code_location"] = fmt.Sprintf("%s:%d", file, line)
	}
	return source
}

func (p *processor) ForceFlush(context.Context) error {
	return nil
}

func (p *processor) Shutdown(context.Context) error {
	if !p.closed.Swap(true) {
		p.active.Clear()
	}
	return nil
}

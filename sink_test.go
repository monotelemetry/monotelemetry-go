package mtel

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
)

func TestDefaultOnce(t *testing.T) {
	defer current.Store(nil)
	var events []string
	sink := SinkFunc(func(ctx context.Context, r Record) {
		events = append(events, r.Source["service"].(string))
	})
	if Init("missing", nil) == nil || Default() != nil {
		t.Fatal("a missing sink must not install a default emitter")
	}
	if err := Init("default", sink); err != nil {
		t.Fatal(err)
	}
	first := Default()
	second := New(Fields{"service": "local"}, sink)
	if SetDefault(nil) == nil || Init("another", sink) == nil || SetDefault(second) == nil || Default() != first {
		t.Fatal("default must be initialized exactly once")
	}
	local := WithEmitter(t.Context(), second)
	Event(local, "a", nil)
	first.Event(local, "b", nil)
	Event(t.Context(), "c", nil)
	if !slices.Equal(events, []string{"local", "default", "default"}) {
		t.Fatal(events)
	}
}

type earlyError struct{}

func (earlyError) Error() string { panic("body evaluated before name filter") }

func TestMultiSinkAndFilters(t *testing.T) {
	var events []string
	sink := SinkFunc(func(ctx context.Context, r Record) {
		events = append(events, r.Name)
	})
	gate := func(name string) bool { return name == "comment.posted" }
	selected := FilterByEvent(sink, func(r Record) bool {
		return r.Context["user_id"] == "U7" && r.Source["service"] == "comments" && r.Body["mentions"] == 1
	})
	redact := func(_ context.Context, r Record) Record {
		delete(r.Context, "user_id")
		delete(r.Source, "service")
		delete(r.Body, "mentions")
		return r
	}
	redacted := SinkFunc(func(_ context.Context, r Record) {
		if r.Context["user_id"] != "" || r.Source["service"] != nil || r.Body["mentions"] != nil {
			t.Fatalf("unredacted record: %v", r)
		}
	})
	composite := MultiSink(
		FilterByName(MapSink(redacted, redact), gate),
		FilterByName(selected, gate),
		FilterByName(sink, func(name string) bool { return name == "notification.sent" }),
	)
	e := New(Fields{"service": "comments"}, composite)
	ctx := With(t.Context(), "user_id", "U7")
	e.Event(ctx, "ignored", Fields{"error": earlyError{}})
	for _, count := range []int{0, 1} {
		e.Event(ctx, "comment.posted", Fields{"mentions": count})
	}
	e.Event(ctx, "notification.sent", nil)
	if !slices.Equal(events, []string{"comment.posted", "notification.sent"}) {
		t.Fatal(events)
	}
	e.Capture(ctx, Record{Name: "comment.posted", Body: Fields{"mentions": 1}})
	if !slices.Equal(events, []string{"comment.posted", "notification.sent", "comment.posted"}) {
		t.Fatal(events)
	}
}

func TestMapSinkFiltersOnTransformedName(t *testing.T) {
	var filtered, delivered []string
	dst := SinkFunc(func(_ context.Context, r Record) {
		delivered = append(delivered, r.Name)
	})
	sink := MapSink(FilterByName(dst, func(name string) bool {
		filtered = append(filtered, name)
		return name == "public"
	}), func(_ context.Context, r Record) Record {
		r.Name = "public"
		return r
	})

	ctx := t.Context()
	app := New(nil, sink)
	app.Event(ctx, "internal", nil)
	app.Capture(ctx, Record{Name: "internal"})
	sink.Emit(ctx, Record{Name: "internal"})

	want := []string{"public", "public", "public"}
	if !slices.Equal(filtered, want) || !slices.Equal(delivered, want) {
		t.Fatalf("filtered %v, delivered %v", filtered, delivered)
	}
}

func TestMultiSinkIsolatesNestedFields(t *testing.T) {
	source := Fields{"labels": map[string]string{"version": "v1"}}
	body := Fields{"items": []Fields{{"sku": "P2"}}, "ids": []int{42}, "empty": nil}
	change := SinkFunc(func(_ context.Context, record Record) {
		record.Source["labels"].(map[string]string)["version"] = "v2"
		record.Body["items"].([]Fields)[0]["sku"] = "other"
		record.Body["ids"].([]int)[0] = 0
	})
	check := SinkFunc(func(_ context.Context, record Record) {
		if record.Source["labels"].(map[string]string)["version"] != "v1" ||
			record.Body["items"].([]Fields)[0]["sku"] != "P2" ||
			record.Body["ids"].([]int)[0] != 42 {
			t.Fatal(record)
		}
	})
	app := New(source, MultiSink(change, check))
	app.Event(t.Context(), "order.created", body)
	check.Emit(t.Context(), Record{Source: source, Body: body})
}

func TestTerminalDistinguishesLogSeverityFromEventFields(t *testing.T) {
	record := Record{
		Name:    "comment.posted",
		Body:    Fields{"level": "user", "note": "a\nb"},
		Source:  Fields{"service": "comments", "component": "api"},
		Context: map[string]string{"post_id": "P42"},
	}
	sink := TerminalSink{}
	line := sink.line(t.Context(), record, false)
	if !strings.HasSuffix(line, " EVENT comment.posted level=\"user\" note=\"a\\nb\" component=\"api\" post_id=\"P42\"\n") {
		t.Fatal(line)
	}
	sink.ShowSource = true
	ctx := context.WithValue(t.Context(), bridge.LogKey{}, bridge.Log{Overrides: map[string]string{"level": "warn"}})
	line = sink.line(ctx, record, true)
	if !strings.Contains(line, "\x1b[33mWARN \x1b[0m comment.posted level=\"user\"") || !strings.Contains(line, "service=\"comments\"") {
		t.Fatal(line)
	}
}

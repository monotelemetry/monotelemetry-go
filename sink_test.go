package mtel

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/monotelemetry/monotelemetry-go/internal/bridge"
)

func TestDefaultOnce(t *testing.T) {
	defer current.Store(nil)
	var events []string
	sink := SinkFunc(func(ctx context.Context, r Record) error {
		events = append(events, r.Source["service"].(string))
		return nil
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
	sink := SinkFunc(func(ctx context.Context, r Record) error {
		events = append(events, r.Name)
		return nil
	})
	failure := errors.New("write failed")
	gate := func(name string) bool { return name == "comment.posted" }
	selected := FilterByEvent(sink, func(r Record) bool {
		return r.Context["user_id"] == "U7" && r.Source["service"] == "comments" && r.Body["mentions"] == 1
	})
	composite := MultiSink(
		TraceIdSink(FilterByName(SinkFunc(func(_ context.Context, r Record) error {
			delete(r.Context, "user_id")
			delete(r.Source, "service")
			delete(r.Body, "mentions")
			return failure
		}), gate)),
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

func TestMultiSinkIsolatesNestedFields(t *testing.T) {
	source := Fields{"labels": map[string]string{"version": "v1"}}
	body := Fields{"items": []Fields{{"sku": "P2"}}, "ids": []int{42}, "empty": nil}
	change := SinkFunc(func(_ context.Context, record Record) error {
		record.Source["labels"].(map[string]string)["version"] = "v2"
		record.Body["items"].([]Fields)[0]["sku"] = "other"
		record.Body["ids"].([]int)[0] = 0
		return nil
	})
	check := SinkFunc(func(_ context.Context, record Record) error {
		if record.Source["labels"].(map[string]string)["version"] != "v1" ||
			record.Body["items"].([]Fields)[0]["sku"] != "P2" ||
			record.Body["ids"].([]int)[0] != 42 {
			t.Fatal(record)
		}
		return nil
	})
	app := New(source, MultiSink(change, check))
	app.Event(t.Context(), "order.created", body)
	if err := check.Emit(t.Context(), Record{Source: source, Body: body}); err != nil {
		t.Fatal(err)
	}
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

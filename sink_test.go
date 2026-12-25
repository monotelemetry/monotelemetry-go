package mtel

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestDefaultOnce(t *testing.T) {
	defer current.Store(nil)
	var events []string
	sink := SinkFunc(func(ctx context.Context, r Record) error {
		events = append(events, r.Source["service"].(string))
		return nil
	})
	first := New(Fields{"service": "default"}, sink)
	second := New(Fields{"service": "local"}, sink)
	if SetDefault(nil) == nil || SetDefault(first) != nil || SetDefault(second) == nil || Init("app") == nil || Default() != first {
		t.Fatal("default must be initialized exactly once")
	}
	local := WithEmitter(t.Context(), second)
	if err := Event(local, "a", nil); err != nil {
		t.Fatal(err)
	}
	if err := first.Event(local, "b", nil); err != nil {
		t.Fatal(err)
	}
	if err := Event(t.Context(), "c", nil); err != nil {
		t.Fatal(err)
	}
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
	selected := FilterSink(sink, func(r Record) bool {
		return r.Context["user_id"] == "U7" && r.Source["service"] == "comments" && r.Body["mentions"] == 1
	})
	composite := MultiSink(
		TraceIdSink(NameFilterSink(SinkFunc(func(_ context.Context, r Record) error {
			delete(r.Context, "user_id")
			delete(r.Source, "service")
			delete(r.Body, "mentions")
			return failure
		}), gate)),
		NameFilterSink(selected, gate),
		NameFilterSink(sink, func(name string) bool { return name == "notification.sent" }),
	)
	e := New(Fields{"service": "comments"}, composite)
	ctx := With(t.Context(), "user_id", "U7")
	if err := e.Event(ctx, "ignored", Fields{"error": earlyError{}}); err != nil {
		t.Fatal(err)
	}
	for _, count := range []int{0, 1} {
		if err := e.Event(ctx, "comment.posted", Fields{"mentions": count}); !errors.Is(err, failure) {
			t.Fatal(err)
		}
	}
	if err := e.Event(ctx, "notification.sent", nil); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(events, []string{"comment.posted", "notification.sent"}) {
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
	if err := app.Event(t.Context(), "order.created", body); err != nil {
		t.Fatal(err)
	}
	if err := check.Emit(t.Context(), Record{Source: source, Body: body}); err != nil {
		t.Fatal(err)
	}
}

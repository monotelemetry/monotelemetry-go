package mtel_test

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/internal/testutil"
	"go.monotelemetry.io/mtel/mtelslog"
)

func TestDefaultOnce(t *testing.T) {
	if _, parent := testutil.RunIsolated(t); parent {
		return
	}
	var events []string
	sink := mtel.SinkFunc(func(ctx context.Context, r mtel.Record) {
		events = append(events, r.Source["service"].(string))
	})
	if mtel.Init("missing", nil) == nil || mtel.Default() != nil {
		t.Fatal("a missing sink must not install a default emitter")
	}
	if err := mtel.Init("default", sink); err != nil {
		t.Fatal(err)
	}
	first := mtel.Default()
	second := mtel.New(mtel.Fields{"service": "local"}, sink)
	if mtel.SetDefault(nil) == nil || mtel.Init("another", sink) == nil || mtel.SetDefault(second) == nil || mtel.Default() != first {
		t.Fatal("default must be initialized exactly once")
	}
	local := mtel.WithEmitter(t.Context(), second)
	mtel.Event(local, "a", nil)
	first.Event(local, "b", nil)
	mtel.Event(t.Context(), "c", nil)
	if !slices.Equal(events, []string{"local", "default", "default"}) {
		t.Fatal(events)
	}
}

func TestContextIgnoresEmptyKeysAndKeepsEmptyValues(t *testing.T) {
	ctx := mtel.With(mtel.With(t.Context(), "region", ""), "", "ignored")
	if _, ok := mtel.Get(ctx, ""); ok {
		t.Fatal("empty key was bound")
	}
	if region, ok := mtel.Get(ctx, "region"); !ok || region != "" {
		t.Fatal("empty value was lost")
	}
	record := mtel.Record{Name: "file.uploaded", Context: map[string]string{"": "original", "project_id": ""}}
	var got map[string]string
	app := mtel.New(nil, mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		got = maps.Clone(r.Context)
	}))
	app.Capture(ctx, record)
	if !maps.Equal(got, map[string]string{"project_id": "", "region": ""}) || record.Context[""] != "original" {
		t.Fatal(got, record.Context)
	}
}

type earlyError struct{}

func (earlyError) Error() string { panic("body evaluated before name filter") }

func TestMultiSinkAndFilters(t *testing.T) {
	var events []string
	sink := mtel.SinkFunc(func(ctx context.Context, r mtel.Record) {
		events = append(events, r.Name)
	})
	gate := func(name string) bool { return name == "comment.posted" }
	selected := mtel.FilterByEvent(sink, func(r mtel.Record) bool {
		return r.Context["user_id"] == "U7" && r.Source["service"] == "comments" && r.Body["mentions"] == 1
	})
	redact := func(_ context.Context, r mtel.Record) mtel.Record {
		delete(r.Context, "user_id")
		delete(r.Source, "service")
		delete(r.Body, "mentions")
		return r
	}
	redacted := mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		if r.Context["user_id"] != "" || r.Source["service"] != nil || r.Body["mentions"] != nil {
			t.Fatalf("unredacted record: %v", r)
		}
	})
	composite := mtel.MultiSink(
		mtel.FilterByName(mtel.MapSink(redacted, redact), gate),
		mtel.FilterByName(selected, gate),
		mtel.FilterByName(sink, func(name string) bool { return name == "notification.sent" }),
	)
	e := mtel.New(mtel.Fields{"service": "comments"}, composite)
	ctx := mtel.With(t.Context(), "user_id", "U7")
	e.Event(ctx, "ignored", mtel.Fields{"error": earlyError{}})
	for _, count := range []int{0, 1} {
		e.Event(ctx, "comment.posted", mtel.Fields{"mentions": count})
	}
	e.Event(ctx, "notification.sent", nil)
	if !slices.Equal(events, []string{"comment.posted", "notification.sent"}) {
		t.Fatal(events)
	}
	e.Capture(ctx, mtel.Record{Name: "comment.posted", Body: mtel.Fields{"mentions": 1}})
	if !slices.Equal(events, []string{"comment.posted", "notification.sent", "comment.posted"}) {
		t.Fatal(events)
	}
}

func TestMapSinkFiltersOnTransformedName(t *testing.T) {
	var filtered, delivered []string
	dst := mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		delivered = append(delivered, r.Name)
	})
	sink := mtel.MapSink(mtel.FilterByName(dst, func(name string) bool {
		filtered = append(filtered, name)
		return name == "public"
	}), func(_ context.Context, r mtel.Record) mtel.Record {
		r.Name = "public"
		return r
	})

	ctx := t.Context()
	app := mtel.New(nil, sink)
	app.Event(ctx, "internal", nil)
	app.Capture(ctx, mtel.Record{Name: "internal"})
	sink.Emit(ctx, mtel.Record{Name: "internal"})

	want := []string{"public", "public", "public"}
	if !slices.Equal(filtered, want) || !slices.Equal(delivered, want) {
		t.Fatalf("filtered %v, delivered %v", filtered, delivered)
	}
}

func TestMultiSinkIsolatesNestedFields(t *testing.T) {
	source := mtel.Fields{"labels": map[string]string{"version": "v1"}}
	body := mtel.Fields{"items": []mtel.Fields{{"sku": "P2"}}, "ids": []int{42}, "empty": nil}
	change := mtel.SinkFunc(func(_ context.Context, record mtel.Record) {
		record.Source["labels"].(map[string]string)["version"] = "v2"
		record.Body["items"].([]mtel.Fields)[0]["sku"] = "other"
		record.Body["ids"].([]int)[0] = 0
	})
	check := mtel.SinkFunc(func(_ context.Context, record mtel.Record) {
		if record.Source["labels"].(map[string]string)["version"] != "v1" ||
			record.Body["items"].([]mtel.Fields)[0]["sku"] != "P2" ||
			record.Body["ids"].([]int)[0] != 42 {
			t.Fatal(record)
		}
	})
	app := mtel.New(source, mtel.MultiSink(change, check))
	app.Event(t.Context(), "order.created", body)
	check.Emit(t.Context(), mtel.Record{Source: source, Body: body})
}

func TestMapSinkIsolatesCallerAndLaterEvents(t *testing.T) {
	labels := map[string]string{"role": "uploader"}
	var seen [][2]string
	output := mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		seen = append(seen, [2]string{r.Body["labels"].(map[string]string)["role"], r.Source["labels"].(map[string]string)["role"]})
	})
	redact := mtel.MapSink(output, func(_ context.Context, r mtel.Record) mtel.Record {
		if r.Name == "first" {
			delete(r.Body["labels"].(map[string]string), "role")
			delete(r.Source["labels"].(map[string]string), "role")
		}
		return r
	})
	app := mtel.New(mtel.Fields{"labels": labels}, redact)
	for _, name := range []string{"first", "second"} {
		app.Event(t.Context(), name, mtel.Fields{"labels": labels})
	}
	if !slices.Equal(seen, [][2]string{{"", ""}, {"uploader", "uploader"}}) || labels["role"] != "uploader" {
		t.Fatal(seen, labels)
	}
}

func TestMultiSinkSeparatesBodyAndSourceWithSharedInput(t *testing.T) {
	labels := map[string]string{"role": "uploader"}
	var seen [][2]string
	output := mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		body := r.Body["labels"].(map[string]string)
		source := r.Source["labels"].(map[string]string)
		seen = append(seen, [2]string{body["role"], source["role"]})
	})
	redact := mtel.MapSink(output, func(_ context.Context, r mtel.Record) mtel.Record {
		delete(r.Body["labels"].(map[string]string), "role")
		return r
	})
	app := mtel.New(mtel.Fields{"labels": labels}, mtel.MultiSink(redact, output))
	app.Event(t.Context(), "file.uploaded", mtel.Fields{"labels": labels})
	if !slices.Equal(seen, [][2]string{{"", "uploader"}, {"uploader", "uploader"}}) || labels["role"] != "uploader" {
		t.Fatal(seen, labels)
	}
}

func TestTerminalPrintsRepeatedFieldNames(t *testing.T) {
	if output, parent := testutil.RunIsolated(t); parent {
		if !strings.HasPrefix(output, "2026-12-28T06:59:45.879Z comment.posted note=\"a\\nb\" post_id=\"local\" post_id=\"P42\"\n") {
			t.Fatal(output)
		}
		if !strings.Contains(output, "\x1b[1;32mcomment.posted\x1b[0m") || strings.Contains(output, "WARN ") {
			t.Fatal(output)
		}
		if !strings.Contains(output, "level=\x1b[0m\"WARN\"") || !strings.Contains(output, "\x1b[2mservice=\x1b[0m\"comments\"") {
			t.Fatal(output)
		}
		return
	}
	plain := mtel.TerminalSink{Color: new(false)}
	plain.Emit(t.Context(), mtel.Record{
		Time:    time.Date(2026, 12, 28, 14, 59, 45, 879123456, time.FixedZone("HKT", 8*60*60)),
		Name:    "comment.posted",
		Body:    mtel.Fields{"post_id": "local", "note": "a\nb"},
		Source:  mtel.Fields{"service": "comments", "component": "api", "code_location": "main.go:15"},
		Context: map[string]string{"post_id": "P42"},
	})
	app := mtel.New(mtel.Fields{"service": "comments"}, mtel.TerminalSink{ShowSource: true, Color: new(true)})
	slog.New(mtelslog.New(app)).Warn("posted", "event_name", "comment.posted")
}

func TestFormattingPanicPreservesOtherFields(t *testing.T) {
	var delivered int
	app := mtel.New(nil, mtel.SinkFunc(func(_ context.Context, r mtel.Record) {
		delivered++
		if value, ok := r.Body["cause"]; !ok || value != nil || r.Body["attempt"] != "first" {
			t.Fatal(r.Body)
		}
	}))
	app.Event(t.Context(), "failed", mtel.Fields{"cause": earlyError{}, "attempt": "first"})
	logger := slog.New(mtelslog.New(app))
	logger.Info("failed", "cause", earlyError{}, "attempt", "first")
	logger.Info("failed", "cause", brokenField{}, "attempt", "first")
	if delivered != 3 {
		t.Fatalf("delivered %d events, want 3", delivered)
	}
}

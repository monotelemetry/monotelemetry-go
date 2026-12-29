# Changelog

## v0.0.3 (2026-12-30)

### Breaking changes

- Replace `opentelemetry.TraceIDSink` with `opentelemetry.SpanContextSink`. For incoming W3C headers, `mtel.TraceIDSink` copies the trace ID only when both IDs are absent.
- Span capture emits one `span` event on completion. Update queries that use `span.started` or `span.ended`. Its `time` is the start time and `body.duration_s` is elapsed time in seconds.

### Features and fixes

- Fill missing `context.trace_id` and `context.span_id` from the active span. If either ID conflicts, keep both fields unchanged. With span capture enabled, events from the same emitter pick up these IDs automatically.
- Keep each OpenTelemetry span event’s name, timestamp and attributes, even when the span ends in a different scope.
- Add indexes and time-based layouts to the bundled ClickHouse, PostgreSQL and ScopeDB schemas. Existing tables require a separate migration.

## v0.0.2 (2026-12-28)

### Breaking changes

- Panics in filters, sinks, flush and shutdown propagate to the caller. An unhandled panic in a background writer terminates the process. Return ordinary write errors to keep later batches running.
- Terminal output prints the event name and original field keys. Set `ShowSource: true` to include source fields such as the caller location.

### Features and fixes

- Write one event per line with `JSONSink`. Use JSON to distinguish identical keys in the body, source and context.
- Encode non-finite numbers as `null` without running field converters twice. Preserve the remaining fields if formatting an error panics.
- Ignore empty context keys and isolate changes made by sibling sinks.
- Send large database events in separate batches and skip oversized BigQuery rows without dropping neighboring rows.

## v0.0.1 (2026-12-27)

- Record events with `mtel.Event` and carry event context and emitter bindings in `context.Context`.
- Propagate W3C Baggage and Trace Context through HTTP and gRPC middleware.
- Send events to the terminal, databases or OpenTelemetry. Capture records from slog, Zap and OpenTelemetry spans.

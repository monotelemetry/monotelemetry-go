# Changelog

## v0.0.1 (2026-12-27)

- Record events with `mtel.Event` and carry event context and emitter bindings in `context.Context`.
- Propagate W3C Baggage and Trace Context through HTTP and gRPC middleware.
- Send events to the terminal, databases or OpenTelemetry. Capture records from slog, Zap and OpenTelemetry spans.

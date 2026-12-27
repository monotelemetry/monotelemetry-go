# MonoTelemetry Go SDK

Read [AGENTS.md](https://github.com/monotelemetry/.github/blob/main/AGENTS.md) and [DESIGN.md](https://github.com/monotelemetry/.github/blob/main/DESIGN.md) from `monotelemetry/.github`. Prefer a local checkout of that repository when available. The shared SDK contracts cover field precedence, propagation and delivery failures.

## Delivery diagnostics

Keep `Sink.Emit`, `SinkFunc`, `Emitter.Flush` and `Emitter.Shutdown` free of error returns. Use `bridge.Warn` or `bridge.WarnBatch` from `internal/bridge` for diagnostics.

## Verification

The root module and [integration module](integration/go.mod) have separate dependency graphs. Run `go mod verify`, `go mod tidy -diff`, `go vet -mod=readonly ./...` and `go test -race -mod=readonly ./...` in each affected module. Run `gofmt -l .` from the repository root.

See [CI](.github/workflows/ci.yml) for the services and environment variables used in integration tests.

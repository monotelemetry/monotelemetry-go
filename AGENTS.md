# MonoTelemetry Go SDK

Read [AGENTS.md](https://github.com/monotelemetry/.github/blob/main/AGENTS.md) and [DESIGN.md](https://github.com/monotelemetry/.github/blob/main/DESIGN.md) from `monotelemetry/.github`. Prefer a local checkout of that repository when available.

## Documentation

- Write Go doc comments for every public package, type, function, method and exported field. Explain defaults, ownership and failure behavior where relevant.
- Give every exported function and method an external `ExampleName` or `ExampleType_Method` in `example_test.go`. For interface methods and type aliases, use a lowercase suffix such as `ExampleSink_emit` so Go links it to the type. Demonstrate shared database sink methods once through a public database package.
- Run `go run -mod=readonly ./internal/checkdocs` from the root module to check coverage. `go test` compiles examples and runs those with `// Output:`. Use expected output for deterministic examples.

## Context and delivery

- For SDK functions that need context, accept `context.Context` as the first argument. Derive bindings from the caller’s context and pass the intended context explicitly to goroutines. Keep cancellation and deadlines intact when adding telemetry fields.
- Let panics in application callbacks, filters and sinks propagate. Limit `recover` to individual field conversions that can fail independently. Preserve the remaining fields and report delivery failures with `bridge.Warn` or `bridge.WarnBatch` from `internal/bridge`.

## Verification

The root module and [integration module](integration/go.mod) have separate dependency graphs. Run `go mod verify`, `go mod tidy -diff`, `go vet -mod=readonly ./...` and `go test -race -mod=readonly ./...` in each affected module. Run `gofmt -l .` from the repository root.

See [CI](.github/workflows/ci.yml) for the services and environment variables used in integration tests.

# MonoTelemetry Go SDK

Read [AGENTS.md](https://github.com/monotelemetry/.github/blob/main/AGENTS.md) and [DESIGN.md](https://github.com/monotelemetry/.github/blob/main/DESIGN.md) from `monotelemetry/.github`. Prefer a local checkout of that repository when available.

## Documentation

- Keep the [README](README.md) runnable from a fresh project. Show installation, two related events, how to verify terminal output, a task boundary, sink selection and shutdown. Link to the SDK guide for integrations.
- Use the same upload and indexing example as the other SDKs and the website. Show an explicit sink, identify fields shared across events and explain when the language captures context.
- Document caller-visible behavior at the public API. Include required imports, setup and cleanup in examples. Use only public entry points. Keep examples offline and make any required external client explicit.
- Write Go doc comments for every public package, type, function, method and exported field. Explain defaults, ownership and failure behavior where relevant.
- Give every exported function and method an external `ExampleName` or `ExampleType_Method` in `example_test.go`. For interface methods and type aliases, use a lowercase suffix such as `ExampleSink_emit` so Go links it to the type. Demonstrate shared database sink methods once through a public database package.
- Run `go run -mod=readonly ./internal/checkdocs` from the root module to check coverage. `go test` compiles examples and runs those with `// Output:`. Use expected output for deterministic examples.

## Delivery diagnostics

Use `bridge.Warn` or `bridge.WarnBatch` from `internal/bridge`.

## Verification

The root module and [integration module](integration/go.mod) have separate dependency graphs. Run `go mod verify`, `go mod tidy -diff`, `go vet -mod=readonly ./...` and `go test -race -mod=readonly ./...` in each affected module. Run `gofmt -l .` from the repository root.

See [CI](.github/workflows/ci.yml) for the services and environment variables used in integration tests.

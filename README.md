# MonoTelemetry for Go

Record domain events in the [MonoTelemetry](https://monotelemetry.io) format. Attach IDs to a Go context once so you can follow related events across goroutines and services.

## Record your first event

Use Go 1.26 or later. In an empty directory, create a module and install the SDK.

```sh
go mod init example.com/uploads
go get github.com/monotelemetry/monotelemetry-go
```

Save this as `main.go`.

```go
package main

import (
	"context"
	"log"

	mtel "github.com/monotelemetry/monotelemetry-go"
)

func main() {
	if err := mtel.Init("uploads", mtel.TerminalSink{}); err != nil {
		log.Fatal(err)
	}

	ctx := mtel.With(context.Background(), "project_id", "P7")
	ctx = mtel.With(ctx, "file_id", "F42")
	mtel.Event(ctx, "file.uploaded", mtel.Fields{"size_bytes": 4096})
}
```

Run `go run .`. Look for `EVENT file.uploaded` and `size_bytes=4096` in your terminal. Every event recorded with `ctx` carries `project_id` and `file_id`.

The [Go SDK guide](https://monotelemetry.io/docs/sdk/go) shows how to carry context across services and send events to a database or OpenTelemetry.

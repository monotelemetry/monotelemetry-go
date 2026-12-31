package propagation_test

import (
	"context"
	"fmt"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/propagation"
)

func ExampleInject() {
	ctx := mtel.With(context.Background(), "file_id", "F42")
	fmt.Println(propagation.Inject(ctx, nil))
	// Output: file_id=F42
}

func ExampleExtract() {
	ctx := mtel.With(context.Background(), "file_id", "F42")
	ctx = propagation.Extract(ctx, []string{"file_id=F99,project_id=P7"})
	fmt.Println(mtel.Get(ctx, "file_id"))
	fmt.Println(mtel.Get(ctx, "project_id"))
	// Output:
	// F42 true
	// P7 true
}

func ExampleExtractTrace() {
	parents := []string{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
	ctx := propagation.ExtractTrace(context.Background(), parents, nil)
	parent, _ := propagation.InjectTrace(ctx)
	fmt.Println(parent == parents[0])
	// Output: true
}

func ExampleInjectTrace() {
	parents := []string{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
	ctx := propagation.ExtractTrace(context.Background(), parents, nil)
	parent, state := propagation.InjectTrace(ctx)
	fmt.Println(parent != "", state == "")
	// Output: true true
}

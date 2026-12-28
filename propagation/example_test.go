package propagation_test

import (
	"context"
	"fmt"

	"go.monotelemetry.io/mtel"
	"go.monotelemetry.io/mtel/propagation"
)

func ExamplePropagator_Inject() {
	ctx := mtel.With(context.Background(), "file_id", "F42")
	p := propagation.Propagator{}
	fmt.Println(p.Inject(ctx, nil))
	// Output: file_id=F42
}

func ExamplePropagator_Extract() {
	ctx := mtel.With(context.Background(), "file_id", "F42")
	p := propagation.Propagator{}
	ctx = p.Extract(ctx, []string{"file_id=F99,project_id=P7"})
	fmt.Println(mtel.Get(ctx, "file_id"))
	fmt.Println(mtel.Get(ctx, "project_id"))
	// Output:
	// F42 true
	// P7 true
}

func ExamplePropagator_ExtractTrace() {
	p := propagation.Propagator{}
	parents := []string{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
	ctx := p.ExtractTrace(context.Background(), parents, nil)
	fmt.Println(propagation.TraceID(ctx))
	// Output: 4bf92f3577b34da6a3ce929d0e0e4736
}

func ExamplePropagator_InjectTrace() {
	p := propagation.Propagator{}
	parents := []string{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
	ctx := p.ExtractTrace(context.Background(), parents, nil)
	parent, state := p.InjectTrace(ctx)
	fmt.Println(parent != "", state == "")
	// Output: true true
}

func ExampleTraceID() {
	fmt.Println(propagation.TraceID(context.Background()) == "")
	// Output: true
}

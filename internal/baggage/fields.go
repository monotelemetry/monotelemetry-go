package baggage

import "context"

type Key struct{}
type Bindings struct {
	Values   map[string]string
	Metadata map[string]string
}

func Fields(ctx context.Context) Bindings {
	b, _ := ctx.Value(Key{}).(Bindings)
	return b
}

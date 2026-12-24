package mtelgrpc

import (
	"context"

	"github.com/monotelemetry/monotelemetry-go"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
)

type handler struct {
	p      mtel.Propagator
	client bool
}

func NewServerHandler(p mtel.Propagator) stats.Handler {
	return handler{p: p}
}

func NewClientHandler(p mtel.Propagator) stats.Handler {
	return handler{p: p, client: true}
}

func (h handler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	if !h.client {
		return h.p.Extract(ctx, metadata.ValueFromIncomingContext(ctx, "baggage"))
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	if v := h.p.Inject(ctx, md.Get("baggage")); v != "" {
		return metadata.AppendToOutgoingContext(ctx, "baggage", v)
	}
	return ctx
}

func (handler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (handler) HandleConn(context.Context, stats.ConnStats)                       {}
func (handler) HandleRPC(context.Context, stats.RPCStats)                         {}

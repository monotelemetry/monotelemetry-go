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

func NewServerHandler(options ...mtel.Propagator) stats.Handler {
	p := propagation(options)
	return handler{p: p}
}

func NewClientHandler(options ...mtel.Propagator) stats.Handler {
	p := propagation(options)
	return handler{p: p, client: true}
}

func (h handler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	if !h.client {
		ctx = h.p.Extract(ctx, metadata.ValueFromIncomingContext(ctx, "baggage"))
		return h.p.ExtractTrace(ctx, metadata.ValueFromIncomingContext(ctx, "traceparent"), metadata.ValueFromIncomingContext(ctx, "tracestate"))
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	if v := h.p.Inject(ctx, md.Get("baggage")); v != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "baggage", v)
	}
	if len(md.Get("traceparent")) == 0 && len(md.Get("tracestate")) == 0 {
		parent, state := h.p.InjectTrace(ctx)
		if parent != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", parent)
		}
		if state != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "tracestate", state)
		}
	}
	return ctx
}

func (handler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (handler) HandleConn(context.Context, stats.ConnStats)                       {}
func (handler) HandleRPC(context.Context, stats.RPCStats)                         {}

func propagation(options []mtel.Propagator) mtel.Propagator {
	if len(options) == 0 {
		return mtel.Propagation()
	}
	if len(options) > 1 {
		panic("expected at most one propagator")
	}
	return options[0]
}

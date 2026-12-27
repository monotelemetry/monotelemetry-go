package mtelgrpc

import (
	"context"

	"github.com/monotelemetry/monotelemetry-go/propagation"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
)

type handler struct {
	client bool
}

func NewServerHandler() stats.Handler {
	return handler{}
}

func NewClientHandler() stats.Handler {
	return handler{client: true}
}

func (h handler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	p := propagation.Propagator{}
	if !h.client {
		ctx = p.Extract(ctx, metadata.ValueFromIncomingContext(ctx, "baggage"))
		return p.ExtractTrace(ctx, metadata.ValueFromIncomingContext(ctx, "traceparent"), metadata.ValueFromIncomingContext(ctx, "tracestate"))
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	if v := p.Inject(ctx, md.Get("baggage")); v != "" {
		if md == nil {
			md = metadata.MD{}
		}
		md.Set("baggage", v)
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	if len(md.Get("traceparent")) == 0 && len(md.Get("tracestate")) == 0 {
		parent, state := p.InjectTrace(ctx)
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

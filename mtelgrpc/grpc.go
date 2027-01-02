// Package mtelgrpc propagates Baggage and Trace Context on trusted gRPC connections.
package mtelgrpc

import (
	"context"
	"slices"

	"go.monotelemetry.io/mtel/propagation"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
)

type handler struct {
	client, baggage, trace bool
}

// NewServerHandler extracts incoming metadata into the RPC context.
func NewServerHandler(options ...propagation.Option) stats.Handler {
	return handler{baggage: !slices.Contains(options, propagation.WithoutBaggage), trace: !slices.Contains(options, propagation.WithoutTraceContext)}
}

// NewClientHandler adds propagation metadata from each outgoing RPC context.
func NewClientHandler(options ...propagation.Option) stats.Handler {
	return handler{client: true, baggage: !slices.Contains(options, propagation.WithoutBaggage), trace: !slices.Contains(options, propagation.WithoutTraceContext)}
}

func (h handler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	if !h.client {
		if h.baggage {
			ctx = propagation.Extract(ctx, metadata.ValueFromIncomingContext(ctx, "baggage"))
		}
		if !h.trace {
			return ctx
		}
		return propagation.ExtractTrace(ctx, metadata.ValueFromIncomingContext(ctx, "traceparent"), metadata.ValueFromIncomingContext(ctx, "tracestate"))
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	if h.baggage {
		if v := propagation.Inject(ctx, md.Get("baggage")); v != "" {
			if md == nil {
				md = metadata.MD{}
			}
			md.Set("baggage", v)
			ctx = metadata.NewOutgoingContext(ctx, md)
		}
	}
	if h.trace && len(md.Get("traceparent")) == 0 && len(md.Get("tracestate")) == 0 {
		parent, state := propagation.InjectTrace(ctx)
		if state != "" {
			return metadata.AppendToOutgoingContext(ctx, "traceparent", parent, "tracestate", state)
		}
		if parent != "" {
			return metadata.AppendToOutgoingContext(ctx, "traceparent", parent)
		}
	}
	return ctx
}

func (handler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (handler) HandleConn(context.Context, stats.ConnStats)                       {}
func (handler) HandleRPC(context.Context, stats.RPCStats)                         {}

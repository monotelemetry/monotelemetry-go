package mtelgrpc_test

import (
	"log"

	"go.monotelemetry.io/mtel/mtelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func ExampleNewServerHandler() {
	server := grpc.NewServer(grpc.StatsHandler(mtelgrpc.NewServerHandler()))
	defer server.Stop()
}

func ExampleNewClientHandler() {
	conn, err := grpc.NewClient(
		"index.internal:443",
		grpc.WithTransportCredentials(credentials.NewTLS(nil)),
		grpc.WithStatsHandler(mtelgrpc.NewClientHandler()),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
}

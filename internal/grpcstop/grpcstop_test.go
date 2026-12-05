package grpcstop

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func startHealth(t *testing.T) (*grpc.Server, *grpc.ClientConn) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	healthpb.RegisterHealthServer(gs, health.NewServer())
	go gs.Serve(lis)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return gs, conn
}

func TestWithinIsGracefulWhenIdle(t *testing.T) {
	gs, _ := startHealth(t)
	if !Within(gs, 2*time.Second) {
		t.Fatal("an idle server should stop gracefully")
	}
}

func TestWithinCutsOffAStreamThatNeverEnds(t *testing.T) {
	gs, conn := startHealth(t)
	// Health.Watch is a server stream that stays open until the client leaves.
	stream, err := healthpb.NewHealthClient(conn).Watch(context.Background(), &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	graceful := Within(gs, 200*time.Millisecond)
	if graceful {
		t.Fatal("an open stream should have forced the hard stop")
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("Within took %v with a 200ms grace", d)
	}
	if _, err := stream.Recv(); err == nil {
		t.Fatal("the stream should have been closed")
	}
}

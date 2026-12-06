package cluster

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/rattnak/lodestone/internal/auth"
	"github.com/rattnak/lodestone/internal/server/pb"
)

const clusterToken = "cluster-secret-cluster-secret-cluster-secret"

func dialWith(t *testing.T, addr string, opts ...grpc.DialOption) pb.LodestoneClient {
	t.Helper()
	opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return pb.NewLodestoneClient(conn)
}

// TestAuthenticatedClusterElectsAndServes: nodes present the shared token to
// one another, so Raft traffic, membership and forwarding all still work, and
// a client with the token can write through any node.
func TestAuthenticatedClusterElectsAndServes(t *testing.T) {
	tc := startClusterAuth(t, 3, 2, 3, clusterToken)
	tc.waitReady(2)

	var addr string
	for a := range tc.servers {
		addr = a
	}
	c := dialWith(t, addr, auth.DialOption(clusterToken))
	deadline := time.Now().Add(20 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, err := c.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("v")})
		cancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("put through an authenticated cluster: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := c.Get(ctx, &pb.GetRequest{Key: []byte("k")})
	if err != nil || !got.Found || string(got.Value) != "v" {
		t.Fatalf("get = %+v, %v", got, err)
	}
}

func TestAuthenticatedClusterRefusesOutsiders(t *testing.T) {
	tc := startClusterAuth(t, 3, 2, 3, clusterToken)
	tc.waitReady(2)
	var addr string
	for a := range tc.servers {
		addr = a
	}
	for name, opts := range map[string][]grpc.DialOption{
		"no token":    nil,
		"wrong token": {auth.DialOption("wrong-wrong-wrong-wrong-wrong-wrong-wrong")},
	} {
		c := dialWith(t, addr, opts...)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, err := c.Put(ctx, &pb.PutRequest{Key: []byte("evil"), Value: []byte("x")})
		cancel()
		if !auth.IsUnauthenticated(err) {
			t.Errorf("%s: Put error = %v, want Unauthenticated", name, err)
		}
	}

	// The internal services are behind the same check: an outsider cannot
	// inject Raft messages or read cluster membership either.
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := pb.NewRaftTransportClient(conn).Send(ctx, &pb.RaftEnvelope{Group: 0, Message: []byte("x")}); !auth.IsUnauthenticated(err) {
		t.Errorf("RaftTransport.Send without a token = %v, want Unauthenticated", err)
	}
	if _, err := pb.NewClusterAdminClient(conn).Describe(ctx, &pb.DescribeRequest{}); !auth.IsUnauthenticated(err) {
		t.Errorf("ClusterAdmin without a token = %v, want Unauthenticated", err)
	}
}

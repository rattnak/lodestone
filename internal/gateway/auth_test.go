package gateway

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc"

	"github.com/rattnak/lodestone/internal/auth"
	"github.com/rattnak/lodestone/internal/client"
	"github.com/rattnak/lodestone/internal/server/pb"
)

// authServer runs a gRPC server that requires token and has a ClusterAdmin
// service registered, so Describe is checked by the auth interceptor rather
// than answered "unimplemented" first (as it is on a standalone server).
func authServer(t *testing.T, token string) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer(auth.ServerOptions(token)...)
	pb.RegisterClusterAdminServer(gs, describeStub{})
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)
	return lis.Addr().String()
}

type describeStub struct {
	pb.UnimplementedClusterAdminServer
}

func (describeStub) Describe(context.Context, *pb.DescribeRequest) (*pb.DescribeResponse, error) {
	return &pb.DescribeResponse{Partitions: 1}, nil
}

func topology(t *testing.T, gw *Gateway) map[string]any {
	t.Helper()
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/topology")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var m map[string]any
	json.NewDecoder(resp.Body).Decode(&m)
	return m
}

// A console without the right token must say the cluster refused it, not
// present the cluster as a "standalone node".
func TestTopologyReportsRejectedToken(t *testing.T) {
	const token = "0123456789abcdef0123456789abcdef"
	addr := authServer(t, token)

	for name, opt := range map[string]grpc.DialOption{
		"no token":    grpc.EmptyDialOption{},
		"wrong token": auth.DialOption("wrong-wrong-wrong-wrong-wrong-wrong"),
	} {
		cl, err := client.Dial(addr, opt)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cl.Close() })
		m := topology(t, New(cl, nil))
		if m["authRejected"] != true || m["standalone"] == true {
			t.Errorf("%s: topology = %v, want authRejected and not standalone", name, m)
		}
	}

	// With the token the stub answers, so the console shows the cluster.
	cl, err := client.Dial(addr, auth.DialOption(token))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	if m := topology(t, New(cl, nil)); m["authRejected"] == true || m["standalone"] == true {
		t.Errorf("with the token: topology = %v, want the cluster's topology", m)
	}
}

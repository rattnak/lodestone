package client

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/rattnak/lodestone/internal/server"
)

// node starts a real single-node server and returns its address and a stop
// function that kills it.
func node(t *testing.T) (addr string, stop func()) {
	t.Helper()
	srv, err := server.New(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(lis)
	// Give Serve a moment to install its gRPC server: Stop before then races
	// with it (see Server.Serve).
	time.Sleep(50 * time.Millisecond)
	stopped := false
	stop = func() {
		if !stopped {
			stopped = true
			srv.Stop()
		}
	}
	t.Cleanup(stop)
	return lis.Addr().String(), stop
}

func TestDialAnyRequiresAnAddress(t *testing.T) {
	if _, err := DialAny(); err == nil {
		t.Fatal("DialAny() with no addresses should fail")
	}
}

func TestDialAnyWorksWithOneAddress(t *testing.T) {
	addr, _ := node(t)
	c, err := DialAny(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Put(context.Background(), []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
}

func TestDialAnySkipsADeadFirstAddress(t *testing.T) {
	// A listener that is closed straight away gives a port nothing serves.
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	dead := l.Addr().String()
	l.Close()

	live, _ := node(t)
	c, err := DialAny(dead, live)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	eventually(t, 10*time.Second, func() error {
		return c.Put(context.Background(), []byte("k"), []byte("v"))
	})
}

// TestDialAnyFailsOverWhenTheServingNodeDies is the case the console needs:
// the node the client is using is killed, and calls resume on another.
func TestDialAnyFailsOverWhenTheServingNodeDies(t *testing.T) {
	a, stopA := node(t)
	b, _ := node(t)
	c, err := DialAny(a, b)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	ctx := context.Background()
	eventually(t, 10*time.Second, func() error { return c.Put(ctx, []byte("before"), []byte("1")) })
	// The two servers are independent single nodes, so a key written through
	// a is only readable on a: that proves which node answered.
	if v, found, err := c.Get(ctx, []byte("before")); err != nil || !found || string(v) != "1" {
		t.Fatalf("expected the first address to serve first: %q found=%v err=%v", v, found, err)
	}

	stopA()
	eventually(t, 15*time.Second, func() error { return c.Put(ctx, []byte("after"), []byte("2")) })
	if v, found, err := c.Get(ctx, []byte("after")); err != nil || !found || string(v) != "2" {
		t.Fatalf("after failover: %q found=%v err=%v", v, found, err)
	}
	if _, found, _ := c.Get(ctx, []byte("before")); found {
		t.Fatal("the key written through the dead node should not exist on the survivor: failover did not move to the other node")
	}
}

func eventually(t *testing.T, timeout time.Duration, f func() error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var err error
	for time.Now().Before(deadline) {
		if err = f(); err == nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("still failing after %s: %v", timeout, err)
}

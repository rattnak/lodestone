package auth

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

const tok = "0123456789abcdef0123456789abcdef"

// start runs a health server (one unary RPC, Check, and one stream, Watch)
// protected by token, and returns its address.
func start(t *testing.T, token string) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer(ServerOptions(token)...)
	healthpb.RegisterHealthServer(gs, health.NewServer())
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)
	return lis.Addr().String()
}

func dial(t *testing.T, addr string, opts ...grpc.DialOption) healthpb.HealthClient {
	t.Helper()
	opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return healthpb.NewHealthClient(conn)
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return c
}

func TestCorrectTokenIsAccepted(t *testing.T) {
	c := dial(t, start(t, tok), DialOption(tok))
	if _, err := c.Check(ctx(t), &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatalf("unary with the right token: %v", err)
	}
	stream, err := c.Watch(ctx(t), &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("stream with the right token: %v", err)
	}
}

func TestMissingOrWrongTokenIsRefused(t *testing.T) {
	addr := start(t, tok)
	cases := map[string][]grpc.DialOption{
		"no token":       nil,
		"wrong token":    {DialOption(strings.Repeat("x", len(tok)))},
		"prefix of it":   {DialOption(tok[:10])},
		"token + suffix": {DialOption(tok + "x")},
	}
	for name, opts := range cases {
		c := dial(t, addr, opts...)
		if _, err := c.Check(ctx(t), &healthpb.HealthCheckRequest{}); !IsUnauthenticated(err) {
			t.Errorf("%s: unary error = %v, want Unauthenticated", name, err)
		}
		// A stream is refused too: the open succeeds client-side, the first
		// receive reports the refusal.
		stream, err := c.Watch(ctx(t), &healthpb.HealthCheckRequest{})
		if err == nil {
			_, err = stream.Recv()
		}
		if !IsUnauthenticated(err) {
			t.Errorf("%s: stream error = %v, want Unauthenticated", name, err)
		}
	}
}

func TestEmptyServerTokenMeansNoAuth(t *testing.T) {
	if got := ServerOptions(""); got != nil {
		t.Fatalf("ServerOptions(\"\") = %v, want none", got)
	}
	c := dial(t, start(t, ""))
	if _, err := c.Check(ctx(t), &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatalf("an unauthenticated server must still serve tokenless clients: %v", err)
	}
}

func TestTokenIsSentAsBearerInAuthorizationHeader(t *testing.T) {
	md, err := perRPC{tok}.GetRequestMetadata(context.Background())
	if err != nil || md["authorization"] != "Bearer "+tok {
		t.Fatalf("metadata = %v, %v", md, err)
	}
}

func TestGeneratedTokensAreLongAndDistinct(t *testing.T) {
	a, err := GenerateToken()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := GenerateToken()
	if len(a) < MinTokenLen || a == b {
		t.Fatalf("tokens %q and %q", a, b)
	}
}

func TestWriteThenLoadTokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tok")
	want, err := WriteTokenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	fi, _ := os.Stat(path)
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("token file mode %o, want 600", fi.Mode().Perm())
	}
	got, err := LoadTokenFile(path)
	if err != nil || got != want {
		t.Fatalf("LoadTokenFile = %q, %v; want %q", got, err, want)
	}
	if _, err := WriteTokenFile(path); err == nil {
		t.Fatal("WriteTokenFile overwrote an existing token file")
	}
	if b, _ := os.ReadFile(path); !strings.Contains(string(b), want) {
		t.Fatal("the existing token was destroyed")
	}
}

func TestLoadTokenFileRefusals(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string, mode os.FileMode) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), mode); err != nil {
			t.Fatal(err)
		}
		os.Chmod(p, mode)
		return p
	}
	cases := map[string]string{
		"world readable": write("open", tok, 0o644),
		"group readable": write("grp", tok, 0o640),
		"too short":      write("short", "hunter2", 0o600),
		"empty":          write("empty", "\n", 0o600),
		"missing":        filepath.Join(dir, "nope"),
		"a directory":    dir,
	}
	for name, p := range cases {
		if _, err := LoadTokenFile(p); err == nil {
			t.Errorf("%s: LoadTokenFile accepted %s", name, p)
		}
	}
	// Surrounding whitespace, such as the trailing newline from an editor, is fine.
	got, err := LoadTokenFile(write("padded", "\n  "+tok+" \n\n", 0o600))
	if err != nil || got != tok {
		t.Fatalf("padded token = %q, %v", got, err)
	}
}

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/rattnak/lodestone/internal/auth"
	"github.com/rattnak/lodestone/internal/client"
	"github.com/rattnak/lodestone/internal/supervisor"
)

func TestLocalSpecsLayout(t *testing.T) {
	specs := localSpecs(3, "127.0.0.1", 7601, "/data")
	want := []supervisor.NodeSpec{
		{ID: "127.0.0.1:7601", Addr: "127.0.0.1:7601", Dir: "/data/n1"},
		{ID: "127.0.0.1:7602", Addr: "127.0.0.1:7602", Dir: "/data/n2"},
		{ID: "127.0.0.1:7603", Addr: "127.0.0.1:7603", Dir: "/data/n3"},
	}
	if !reflect.DeepEqual(specs, want) {
		t.Fatalf("specs = %+v\nwant   %+v", specs, want)
	}
}

func TestLocalArgsFirstLaunch(t *testing.T) {
	specs := localSpecs(3, "127.0.0.1", 7601, "/data")

	founder := localArgs(specs, specs[0], false, 8, 3)
	wantFounder := []string{"cluster", "-addr", "127.0.0.1:7601", "-data", "/data/n1",
		"-partitions", "8", "-rf", "3", "-bootstrap"}
	if !reflect.DeepEqual(founder, wantFounder) {
		t.Fatalf("founder args = %v\nwant %v", founder, wantFounder)
	}

	joiner := localArgs(specs, specs[2], false, 8, 3)
	wantJoiner := []string{"cluster", "-addr", "127.0.0.1:7603", "-data", "/data/n3",
		"-partitions", "8", "-rf", "3", "-seeds", "127.0.0.1:7601"}
	if !reflect.DeepEqual(joiner, wantJoiner) {
		t.Fatalf("joiner args = %v\nwant %v", joiner, wantJoiner)
	}
}

// A relaunch must never re-bootstrap — not even the founder — and must point
// at every peer, so a node can still rejoin when the founder is the one down.
func TestLocalArgsRestartRejoinsThroughAllPeers(t *testing.T) {
	specs := localSpecs(3, "127.0.0.1", 7601, "/data")
	for i, s := range specs {
		args := localArgs(specs, s, true, 8, 3)
		for _, a := range args {
			if a == "-bootstrap" {
				t.Fatalf("node %d restarted with -bootstrap: %v", i, args)
			}
		}
		var seeds string
		for j, a := range args {
			if a == "-seeds" {
				seeds = args[j+1]
			}
		}
		var others []string
		for j, o := range specs {
			if j != i {
				others = append(others, o.Addr)
			}
		}
		if want := others[0] + "," + others[1]; seeds != want {
			t.Fatalf("node %d restart seeds = %q, want %q (every peer, never itself)", i, seeds, want)
		}
	}
}

func TestLocalArgsSingleNodeRestartHasNoSeeds(t *testing.T) {
	specs := localSpecs(1, "127.0.0.1", 7601, "/data")
	for _, a := range localArgs(specs, specs[0], true, 8, 3) {
		if a == "-seeds" || a == "-bootstrap" {
			t.Fatalf("a lone node has nothing to join; got %q", a)
		}
	}
}

// freeBasePort finds n consecutive free ports.
func freeBasePort(t *testing.T, n int) int {
	t.Helper()
	for base := 24000; base < 60000; base += 37 {
		var ls []net.Listener
		ok := true
		for i := 0; i < n; i++ {
			l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", base+i))
			if err != nil {
				ok = false
				break
			}
			ls = append(ls, l)
		}
		for _, l := range ls {
			l.Close()
		}
		if ok {
			return base
		}
	}
	t.Fatal("no free port range")
	return 0
}

// eventually retries f until it returns nil or the timeout passes.
func eventually(t *testing.T, timeout time.Duration, what string, f func() error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var err error
	for time.Now().Before(deadline) {
		if err = f(); err == nil {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("%s: still failing after %s: %v", what, timeout, err)
}

// TestLocalClusterSurvivesKillAndRestart runs three real node processes under
// the supervisor, kills one, checks the survivors keep serving every key, then
// restarts it and checks it rejoins and sees the data written while it was
// down. It is the end-to-end proof that the restart arguments actually work.
func TestLocalClusterSurvivesKillAndRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary and runs a real 3-process cluster")
	}
	root := t.TempDir()
	bin := filepath.Join(root, "lodestone")
	build := exec.Command("go", "build", "-o", bin, "github.com/rattnak/lodestone/cmd/lodestone")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		t.Fatalf("build: %v", err)
	}

	specs := localSpecs(3, "127.0.0.1", freeBasePort(t, 3), filepath.Join(root, "data"))
	launcher := supervisor.ExecLauncher{
		Binary: bin,
		Args: func(spec supervisor.NodeSpec, restart bool) []string {
			return localArgs(specs, spec, restart, 4, 3)
		},
		LogDir: filepath.Join(root, "logs"),
	}
	sup := supervisor.New(launcher.Launch, specs)
	t.Cleanup(func() {
		sup.Shutdown(5 * time.Second)
		if t.Failed() { // surface node output when the test fails
			for _, s := range specs {
				name := strings.ReplaceAll(s.ID, ":", "_") + ".log"
				if b, err := os.ReadFile(filepath.Join(root, "logs", name)); err == nil {
					t.Logf("--- %s ---\n%s", s.ID, b)
				}
			}
		}
	})

	if err := sup.Start(specs[0].ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, "founder listening", func() error {
		c, err := net.DialTimeout("tcp", specs[0].Addr, 200*time.Millisecond)
		if err == nil {
			c.Close()
		}
		return err
	})
	for _, s := range specs[1:] {
		if err := sup.Start(s.ID); err != nil {
			t.Fatal(err)
		}
	}

	dial := func(i int) *client.Client {
		c, err := client.Dial(specs[i].Addr)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	c1, c3 := dial(0), dial(2)
	ctx := context.Background()

	put := func(c *client.Client, k, v string) error {
		cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		return c.Put(cctx, []byte(k), []byte(v))
	}
	get := func(c *client.Client, k string) (string, error) {
		cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		v, found, err := c.Get(cctx, []byte(k))
		if err != nil {
			return "", err
		}
		if !found {
			return "", fmt.Errorf("key %q not found", k)
		}
		return string(v), nil
	}

	// Healthy cluster: a write through one node is readable through another.
	eventually(t, 30*time.Second, "initial write", func() error { return put(c1, "k-before", "1") })
	eventually(t, 15*time.Second, "initial read via a different node", func() error {
		v, err := get(c3, "k-before")
		if err == nil && v != "1" {
			err = fmt.Errorf("got %q", v)
		}
		return err
	})

	// Kill each of a follower and then the founder, as a crash would. The two
	// survivors are always a majority. The founder is the interesting one: its
	// first launch bootstrapped, so its relaunch must rejoin through its peers
	// rather than re-found the cluster.
	for round, victim := range []int{2, 0} {
		survivor := 1 // never a victim, so always up
		tag := fmt.Sprintf("round %d (kill n%d)", round, victim+1)

		if err := sup.Kill(specs[victim].ID); err != nil {
			t.Fatal(err)
		}
		keys := make([]string, 8)
		for i := range keys {
			keys[i] = fmt.Sprintf("k-r%d-%d", round, i)
			k := keys[i]
			eventually(t, 30*time.Second, tag+": write with a node down: "+k, func() error {
				return put(dial(survivor), k, "x")
			})
		}
		for _, k := range keys {
			k := k
			eventually(t, 15*time.Second, tag+": read with a node down: "+k, func() error {
				_, err := get(dial(survivor), k)
				return err
			})
		}

		// Bring it back. It must come up as a rejoin, not a fresh cluster.
		if err := sup.Start(specs[victim].ID); err != nil {
			t.Fatal(err)
		}
		eventually(t, 30*time.Second, tag+": restarted node serves writes made while it was down", func() error {
			c := dial(victim)
			for _, k := range keys {
				if _, err := get(c, k); err != nil {
					return err
				}
			}
			return nil
		})
		// A Get can be forwarded to the other nodes, so also ask the restarted
		// node what it hosts itself: it must have reopened its groups from disk
		// and learned who leads them, i.e. genuinely rejoined.
		eventually(t, 30*time.Second, tag+": restarted node hosts groups with known leaders", func() error {
			dctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			topo, err := dial(victim).Describe(dctx)
			if err != nil {
				return err
			}
			if len(topo.Groups) == 0 {
				return fmt.Errorf("restarted node hosts no groups")
			}
			for _, g := range topo.Groups {
				if g.Leader == "" {
					return fmt.Errorf("group %d has no known leader", g.ID)
				}
			}
			return nil
		})
		if st := sup.Status()[victim]; st.State != supervisor.StateRunning || st.Starts != 2 {
			t.Fatalf("%s: restarted node status = %+v", tag, st)
		}
		// Let the cluster settle before the next round takes another node.
		eventually(t, 30*time.Second, tag+": cluster accepts writes again", func() error {
			return put(c1, "settle", tag)
		})
	}
}

func TestClusterLocalRejectsUnsafeConsoleFlags(t *testing.T) {
	// All of these must fail before any node process is started.
	for name, args := range map[string][]string{
		"admin without a dashboard": {"-admin"},
		"admin on every interface":  {"-admin", "-dashboard", ":0"},
		"admin on a LAN address":    {"-admin", "-dashboard", "192.168.1.5:8437"},
		"zero nodes":                {"-nodes", "0"},
	} {
		if err := runClusterLocal(args); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestClusterLocalRejectsBusyConsolePort(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := runClusterLocal([]string{"-dashboard", l.Addr().String()}); err == nil {
		t.Fatal("a console address that is already in use should fail up front")
	}
}

// TestClusterLocalConsoleControls runs the real binary with the console and
// admin API enabled and drives it over HTTP exactly as the page does: the
// token comes from the printed link, a node is killed and restarted, and the
// console keeps reaching the cluster after the founder dies.
func TestClusterLocalConsoleControls(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary and runs a real 3-process cluster")
	}
	root := t.TempDir()
	bin := filepath.Join(root, "lodestone")
	build := exec.Command("go", "build", "-o", bin, "github.com/rattnak/lodestone/cmd/lodestone")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		t.Fatalf("build: %v", err)
	}
	base := freeBasePort(t, 3)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dash := lis.Addr().String()
	lis.Close()

	cmd := exec.Command(bin, "cluster-local", "-nodes", "3", "-data", filepath.Join(root, "data"),
		"-base-port", strconv.Itoa(base), "-partitions", "4",
		"-dashboard", dash, "-admin", "-no-embed")
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	var outMu sync.Mutex
	linkc := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			line := sc.Text()
			outMu.Lock()
			out.WriteString(line + "\n")
			outMu.Unlock()
			if i := strings.Index(line, "#token="); i >= 0 {
				select {
				case linkc <- line[i+len("#token="):]:
				default:
				}
			}
		}
	}()
	t.Cleanup(func() {
		cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() { cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			cmd.Process.Kill()
			<-done
		}
		if t.Failed() {
			outMu.Lock()
			t.Logf("cluster-local output:\n%s", out.String())
			outMu.Unlock()
		}
	})

	var token string
	select {
	case token = <-linkc:
	case <-time.After(30 * time.Second):
		t.Fatal("no console link printed")
	}
	if len(token) < 32 {
		t.Fatalf("token %q looks too short", token)
	}

	baseURL := "http://" + dash
	call := func(method, path string, withToken bool) (int, map[string]any) {
		req, _ := http.NewRequest(method, baseURL+path, nil)
		if withToken {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var m map[string]any
		json.NewDecoder(resp.Body).Decode(&m)
		return resp.StatusCode, m
	}
	nodeState := func(i int) string {
		_, m := call("GET", "/api/nodes", true)
		nodes, _ := m["nodes"].([]any)
		if i >= len(nodes) {
			return ""
		}
		n, _ := nodes[i].(map[string]any)
		s, _ := n["state"].(string)
		return s
	}
	node := func(i int) string { return fmt.Sprintf("127.0.0.1:%d", base+i) }

	// Locked without the token, and the token alone is enough.
	if code, _ := call("GET", "/api/nodes", false); code != http.StatusUnauthorized {
		t.Fatalf("GET /api/nodes without a token = %d, want 401", code)
	}
	if code, _ := call("POST", "/api/nodes/"+node(1)+"/kill", false); code != http.StatusUnauthorized {
		t.Fatalf("kill without a token = %d, want 401", code)
	}
	eventually(t, 20*time.Second, "all nodes running", func() error {
		for i := 0; i < 3; i++ {
			if s := nodeState(i); s != "running" {
				return fmt.Errorf("node %d is %q", i, s)
			}
		}
		return nil
	})
	// The unauthenticated kill above must not have done anything.
	if s := nodeState(1); s != "running" {
		t.Fatalf("a refused kill took node 2 to %q", s)
	}

	// Kill the founder through the API: the console must stay up and keep
	// reaching the cluster through the survivors.
	if code, m := call("POST", "/api/nodes/"+node(0)+"/kill", true); code != 200 {
		t.Fatalf("kill founder = %d %v", code, m)
	}
	if s := nodeState(0); s != "killed" {
		t.Fatalf("founder is %q after kill", s)
	}
	eventually(t, 30*time.Second, "console reaches the cluster with the founder down", func() error {
		code, m := call("GET", "/api/topology", false)
		if code != 200 {
			return fmt.Errorf("topology status %d", code)
		}
		if _, ok := m["nodes"]; !ok {
			return fmt.Errorf("topology says %v (console is not reaching a live node yet)", m)
		}
		return nil
	})

	// Conflicts are reported, not hidden.
	if code, _ := call("POST", "/api/nodes/"+node(0)+"/kill", true); code != http.StatusConflict {
		t.Fatalf("killing an already-killed node = %d, want 409", code)
	}
	if code, _ := call("POST", "/api/nodes/127.0.0.1:1/kill", true); code != http.StatusNotFound {
		t.Fatalf("killing an unknown node = %d, want 404", code)
	}

	// Bring it back.
	if code, m := call("POST", "/api/nodes/"+node(0)+"/start", true); code != 200 {
		t.Fatalf("restart founder = %d %v", code, m)
	}
	eventually(t, 10*time.Second, "founder running again", func() error {
		if s := nodeState(0); s != "running" {
			return fmt.Errorf("founder is %q", s)
		}
		return nil
	})
}

// TestClusterLocalWithAuthToken runs real node processes and the console with
// a shared token file: the console and a client holding the token work, one
// without it is refused by every node, and the token never shows up in any
// process's arguments.
func TestClusterLocalWithAuthToken(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary and runs a real 3-process cluster")
	}
	root := t.TempDir()
	bin := filepath.Join(root, "lodestone")
	build := exec.Command("go", "build", "-o", bin, "github.com/rattnak/lodestone/cmd/lodestone")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		t.Fatalf("build: %v", err)
	}

	// Create the token with the real command.
	tokenFile := filepath.Join(root, "token")
	if out, err := exec.Command(bin, "auth-token", tokenFile).CombinedOutput(); err != nil {
		t.Fatalf("auth-token: %v\n%s", err, out)
	}
	tokenBytes, _ := os.ReadFile(tokenFile)
	token := strings.TrimSpace(string(tokenBytes))
	if out, err := exec.Command(bin, "auth-token", tokenFile).CombinedOutput(); err == nil {
		t.Fatalf("auth-token overwrote an existing file:\n%s", out)
	}

	base := freeBasePort(t, 3)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dash := lis.Addr().String()
	lis.Close()

	cmd := exec.Command(bin, "cluster-local", "-nodes", "3", "-data", filepath.Join(root, "data"),
		"-base-port", strconv.Itoa(base), "-partitions", "4",
		"-dashboard", dash, "-no-embed", "-auth-token-file", tokenFile)
	var out strings.Builder
	var outMu sync.Mutex
	stderr, _ := cmd.StderrPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			outMu.Lock()
			out.WriteString(sc.Text() + "\n")
			outMu.Unlock()
		}
	}()
	t.Cleanup(func() {
		cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() { cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			cmd.Process.Kill()
			<-done
		}
		if t.Failed() {
			outMu.Lock()
			t.Logf("cluster-local output:\n%s", out.String())
			outMu.Unlock()
		}
	})

	addrs := make([]string, 3)
	for i := range addrs {
		addrs[i] = fmt.Sprintf("127.0.0.1:%d", base+i)
	}
	put := func(c *client.Client, k string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		return c.Put(ctx, []byte(k), []byte("v"))
	}
	authed, err := client.Dial(addrs[1], auth.DialOption(token))
	if err != nil {
		t.Fatal(err)
	}
	defer authed.Close()
	eventually(t, 40*time.Second, "write with the token", func() error { return put(authed, "k") })

	// Every node refuses a client without the token, and one with a wrong one.
	for _, addr := range addrs {
		for name, opts := range map[string][]grpc.DialOption{
			"no token":    nil,
			"wrong token": {auth.DialOption(strings.Repeat("a", len(token)))},
		} {
			c, err := client.Dial(addr, opts...)
			if err != nil {
				t.Fatal(err)
			}
			if err := put(c, "evil"); !auth.IsUnauthenticated(err) {
				t.Errorf("%s via %s: Put = %v, want Unauthenticated", name, addr, err)
			}
			c.Close()
		}
	}

	// The console authenticates to the cluster with the same token: without
	// it /api/topology would fail, since Describe needs the token too.
	eventually(t, 20*time.Second, "console reads topology through the token", func() error {
		resp, err := http.Get("http://" + dash + "/api/topology")
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		var topo struct {
			AuthRejected bool  `json:"authRejected"`
			Standalone   bool  `json:"standalone"`
			Groups       []any `json:"groups"`
		}
		json.NewDecoder(resp.Body).Decode(&topo)
		// The handler answers 200 for every failure, so the body is what counts.
		if topo.AuthRejected || topo.Standalone || len(topo.Groups) == 0 {
			return fmt.Errorf("topology = %+v, want the cluster's groups", topo)
		}
		return nil
	})

	// The token lives in a file, so it must not be in anyone's argv.
	ps, err := exec.Command("ps", "-axo", "args").Output()
	if err != nil {
		t.Skipf("ps unavailable: %v", err)
	}
	if strings.Contains(string(ps), token) {
		t.Fatal("the auth token appears in a process's arguments")
	}
	if !strings.Contains(string(ps), "-auth-token-file") {
		t.Fatal("expected the nodes to have been started with -auth-token-file")
	}
}

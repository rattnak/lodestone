package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/rattnak/lodestone/internal/auth"
	"github.com/rattnak/lodestone/internal/client"
	"github.com/rattnak/lodestone/internal/embed"
	"github.com/rattnak/lodestone/internal/gateway"
	"github.com/rattnak/lodestone/internal/supervisor"
)

// localSpecs lays out n nodes on consecutive ports of host, each with its own
// data directory under dataRoot. The first node is the cluster's founder.
func localSpecs(n int, host string, basePort int, dataRoot string) []supervisor.NodeSpec {
	specs := make([]supervisor.NodeSpec, n)
	for i := range specs {
		addr := net.JoinHostPort(host, strconv.Itoa(basePort+i))
		specs[i] = supervisor.NodeSpec{
			ID:   addr,
			Addr: addr,
			Dir:  filepath.Join(dataRoot, fmt.Sprintf("n%d", i+1)),
		}
	}
	return specs
}

// localArgs builds the `lodestone cluster` arguments for one node.
//
// On first launch the founder (specs[0]) bootstraps the cluster and every
// other node joins through it. After that the cluster exists, so every launch
// is a rejoin: no node bootstraps again, and each one is pointed at all of its
// peers so it can find a live one even when the founder is the node that went
// down.
func localArgs(specs []supervisor.NodeSpec, spec supervisor.NodeSpec, restart bool, partitions, rf int) []string {
	args := []string{
		"cluster",
		"-addr", spec.Addr,
		"-data", spec.Dir,
		"-partitions", strconv.Itoa(partitions),
		"-rf", strconv.Itoa(rf),
	}
	founder := specs[0].ID == spec.ID
	switch {
	case !restart && founder:
		args = append(args, "-bootstrap")
	case !restart:
		args = append(args, "-seeds", specs[0].Addr)
	default:
		seeds := ""
		for _, s := range specs {
			if s.ID == spec.ID {
				continue
			}
			if seeds != "" {
				seeds += ","
			}
			seeds += s.Addr
		}
		if seeds != "" {
			args = append(args, "-seeds", seeds)
		}
	}
	return args
}

// waitListening blocks until addr accepts TCP connections or the timeout
// passes. The founder must be up before the others try to join through it.
func waitListening(ctx context.Context, addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			c.Close()
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("%s did not start listening within %s", addr, timeout)
}

func runClusterLocal(args []string) error {
	fs := flag.NewFlagSet("cluster-local", flag.ExitOnError)
	nodes := fs.Int("nodes", 3, "number of nodes")
	data := fs.String("data", "./local-cluster", "root directory for node data and logs")
	host := fs.String("host", "127.0.0.1", "host the nodes listen on")
	basePort := fs.Int("base-port", 7601, "port of the first node; the rest follow")
	partitions := fs.Int("partitions", 8, "partition count")
	rf := fs.Int("rf", 3, "replication factor")
	dash := fs.String("dashboard", "", "also serve the web console on this address (e.g. 127.0.0.1:8437)")
	admin := fs.Bool("admin", false, "enable node kill/start in the console (needs -dashboard; loopback only)")
	ollamaURL := fs.String("ollama", embed.DefaultBaseURL, "Ollama base URL (for text search)")
	model := fs.String("model", embed.DefaultModel, "embedding model")
	noEmbed := fs.Bool("no-embed", false, "disable text search (vector-only)")
	loadToken := authFlag(fs)
	fs.Parse(args)
	if *nodes < 1 {
		return fmt.Errorf("-nodes must be at least 1")
	}
	token, tokenPath, err := loadToken()
	if err != nil {
		return err
	}
	// Refuse unsafe or unusable console settings before starting a single
	// process, so a typo does not leave a cluster running with no console.
	if *dash != "" {
		l, err := net.Listen("tcp", *dash)
		if err != nil {
			return fmt.Errorf("-dashboard %s: %w", *dash, err)
		}
		l.Close()
	}
	if *admin {
		if *dash == "" {
			return fmt.Errorf("-admin needs -dashboard: the controls live in the console")
		}
		if err := gateway.ValidateAdminAddr(*dash); err != nil {
			return err
		}
	}

	exe, err := os.Executable()
	if err != nil {
		return err
	}
	specs := localSpecs(*nodes, *host, *basePort, *data)
	launcher := supervisor.ExecLauncher{
		Binary: exe,
		Args: func(spec supervisor.NodeSpec, restart bool) []string {
			a := localArgs(specs, spec, restart, *partitions, *rf)
			if tokenPath != "" {
				// Each node reads the same file; the token never appears in argv.
				a = append(a, "-auth-token-file", tokenPath)
			}
			return a
		},
		LogDir: filepath.Join(*data, "logs"),
	}
	sup := supervisor.New(launcher.Launch, specs)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	defer sup.Shutdown(5 * time.Second)

	for i, s := range specs {
		if err := sup.Start(s.ID); err != nil {
			return err
		}
		if i == 0 {
			if err := waitListening(ctx, s.Addr, 10*time.Second); err != nil {
				return err
			}
		}
	}

	fmt.Fprintf(os.Stderr, "lodestone local cluster: %d nodes, logs in %s\n", len(specs), filepath.Join(*data, "logs"))
	for _, st := range sup.Status() {
		fmt.Fprintf(os.Stderr, "  %s  pid %d\n", st.Addr, st.PID)
	}
	if *dash != "" {
		if err := serveLocalConsole(ctx, sup, specs, *dash, *admin, embedderFor(*noEmbed, *ollamaURL, *model), token); err != nil {
			return err
		}
	}
	fmt.Fprintf(os.Stderr, "press Ctrl-C to stop all nodes\n")
	<-ctx.Done()
	fmt.Fprintln(os.Stderr, "stopping nodes...")
	return nil
}

func embedderFor(disabled bool, url, model string) embed.Embedder {
	if disabled {
		return nil
	}
	return embed.NewClient(url, model)
}

// serveLocalConsole runs the web console in this process, pointed at every
// node so it keeps working while nodes are killed. With admin set it also
// exposes the supervisor as the node controller, behind a fresh token that is
// printed once as a URL fragment: fragments are never sent to a server or
// written to an access log, and the page strips it after reading it.
func serveLocalConsole(ctx context.Context, sup *supervisor.Supervisor, specs []supervisor.NodeSpec,
	addr string, admin bool, embedder embed.Embedder, dataToken string) error {
	addrs := make([]string, len(specs))
	for i, s := range specs {
		addrs[i] = s.Addr
	}
	cl, err := client.DialAnyWith(addrs, auth.DialOption(dataToken))
	if err != nil {
		return err
	}
	gw := gateway.New(cl, embedder)

	url := "http://" + addr + "/"
	if admin {
		token, err := gateway.NewAdminToken()
		if err != nil {
			return err
		}
		err = gw.EnableAdmin(gateway.AdminConfig{
			Token: token, Controller: sup,
			Logf: func(f string, a ...any) { fmt.Fprintf(os.Stderr, f+"\n", a...) },
		})
		if err != nil {
			return err
		}
		url += "#token=" + token
	}
	go func() {
		if err := gw.Serve(ctx, addr); err != nil {
			fmt.Fprintln(os.Stderr, "console:", err)
		}
		cl.Close()
	}()
	if admin {
		fmt.Fprintf(os.Stderr, "console with node controls (this link carries the admin token; keep it private):\n  %s\n", url)
	} else {
		fmt.Fprintf(os.Stderr, "console: %s\n", url)
	}
	return nil
}

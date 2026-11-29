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
	fs.Parse(args)
	if *nodes < 1 {
		return fmt.Errorf("-nodes must be at least 1")
	}

	exe, err := os.Executable()
	if err != nil {
		return err
	}
	specs := localSpecs(*nodes, *host, *basePort, *data)
	launcher := supervisor.ExecLauncher{
		Binary: exe,
		Args: func(spec supervisor.NodeSpec, restart bool) []string {
			return localArgs(specs, spec, restart, *partitions, *rf)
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
	fmt.Fprintf(os.Stderr, "press Ctrl-C to stop all nodes\n")
	<-ctx.Done()
	fmt.Fprintln(os.Stderr, "stopping nodes...")
	return nil
}

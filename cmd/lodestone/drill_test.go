package main

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"google.golang.org/grpc/status"

	"github.com/rattnak/lodestone/internal/client"
	"github.com/rattnak/lodestone/internal/supervisor"
)

// The failover drill is the demo's central claim made into a test: with real
// node processes, kill the node leading the most partitions, bring it back,
// kill the next leader, bring that back, all while clients keep reading and
// writing — and the recorded history must still be linearizable.
//
// internal/cluster already checks linearizability with an in-process harness
// that injects network faults. This one differs in what fails: whole OS
// processes die by SIGKILL and restart from their data directories, and the
// clients are ordinary gRPC clients that fail over between nodes. It has its
// own small register model rather than importing that test's, which is
// unexported and tied to its harness.

type drillOp struct {
	op    string // "put" | "get"
	key   string
	value string
}

var drillModel = porcupine.Model{
	// Each key is an independent register; partitioning keeps the check
	// tractable.
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range history {
			k := op.Input.(drillOp).key
			byKey[k] = append(byKey[k], op)
		}
		var out [][]porcupine.Operation
		for _, ops := range byKey {
			out = append(out, ops)
		}
		return out
	},
	Init: func() any { return "" },
	Step: func(state, input, output any) (bool, any) {
		in := input.(drillOp)
		if in.op == "put" {
			return true, in.value
		}
		return output.(string) == state.(string), state
	},
	Equal: func(a, b any) bool { return a.(string) == b.(string) },
}

// A checker that never says no proves nothing, so pin it first: a read that
// returns an older value after a newer write completed must be rejected.
func TestDrillModelRejectsAStaleRead(t *testing.T) {
	stale := []porcupine.Operation{
		{ClientId: 0, Input: drillOp{"put", "k", "A"}, Output: "", Call: 0, Return: 10},
		{ClientId: 0, Input: drillOp{"put", "k", "B"}, Output: "", Call: 20, Return: 30},
		{ClientId: 1, Input: drillOp{"get", "k", ""}, Output: "A", Call: 40, Return: 50},
	}
	if porcupine.CheckOperations(drillModel, stale) {
		t.Fatal("checker accepted a stale read; the drill's verdict would mean nothing")
	}
	fresh := append([]porcupine.Operation{}, stale[:2]...)
	fresh = append(fresh, porcupine.Operation{ClientId: 1, Input: drillOp{"get", "k", ""}, Output: "B", Call: 40, Return: 50})
	if !porcupine.CheckOperations(drillModel, fresh) {
		t.Fatal("checker rejected a legal history")
	}
}

func TestDrillModelTreatsAPendingWriteAsMayOrMayNotHaveHappened(t *testing.T) {
	const pending = int64(math.MaxInt64)
	// A write whose outcome the client never learned: a later read may see
	// either the old value or the pending one.
	for _, seen := range []string{"A", "P"} {
		ops := []porcupine.Operation{
			{ClientId: 0, Input: drillOp{"put", "k", "A"}, Output: "", Call: 0, Return: 10},
			{ClientId: 1, Input: drillOp{"put", "k", "P"}, Output: "", Call: 15, Return: pending},
			{ClientId: 2, Input: drillOp{"get", "k", ""}, Output: seen, Call: 40, Return: 50},
		}
		if !porcupine.CheckOperations(drillModel, ops) {
			t.Errorf("reading %q after a pending write should be allowed", seen)
		}
	}
}

// leaderNode returns the index of the live node that leads the most
// partitions, according to each live node's own view.
func leaderNode(t *testing.T, specs []supervisor.NodeSpec, alive map[int]bool) int {
	t.Helper()
	counts := map[string]int{}
	for i, s := range specs {
		if !alive[i] {
			continue
		}
		c, err := client.Dial(s.Addr)
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		topo, err := c.Describe(ctx)
		cancel()
		c.Close()
		if err != nil {
			continue
		}
		for _, g := range topo.Groups {
			if g.Leader != "" {
				counts[g.Leader]++
			}
		}
	}
	best, bestN := -1, 0
	for i, s := range specs {
		if alive[i] && counts[s.Addr] > bestN {
			best, bestN = i, counts[s.Addr]
		}
	}
	if best < 0 {
		for i := range specs { // no leader visible yet: any live node will do
			if alive[i] {
				return i
			}
		}
	}
	return best
}

func TestFailoverDrillKeepsServingAndStaysLinearizable(t *testing.T) {
	if testing.Short() {
		t.Skip("runs a real 3-process cluster for ~20s")
	}
	// ~20s of real processes is too much for every pull request, so the
	// required CI check skips it and the nightly torture job runs it
	// (LODESTONE_DRILL=1). Locally it runs by default.
	if os.Getenv("CI") != "" && os.Getenv("LODESTONE_DRILL") == "" {
		t.Skip("skipped in per-PR CI; the nightly torture job runs it (set LODESTONE_DRILL=1 to force)")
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
	t.Cleanup(func() { sup.Shutdown(5 * time.Second) })

	if err := sup.Start(specs[0].ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, "founder listening", func() error {
		return waitListening(context.Background(), specs[0].Addr, 200*time.Millisecond)
	})
	for _, s := range specs[1:] {
		if err := sup.Start(s.ID); err != nil {
			t.Fatal(err)
		}
	}
	addrs := []string{specs[0].Addr, specs[1].Addr, specs[2].Addr}
	alive := map[int]bool{0: true, 1: true, 2: true}

	// Wait for a healthy cluster before the drill starts.
	warm, err := client.DialAny(addrs...)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, "cluster accepts a write", func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return warm.Put(ctx, []byte("warmup"), []byte("1"))
	})
	warm.Close()

	// --- record a history while the drill runs ---
	const (
		clients = 4
		keys    = 3
		opTime  = 2 * time.Second
		// failBackoff is how long a client waits after a failed operation.
		failBackoff = 300 * time.Millisecond
		pending     = int64(math.MaxInt64)
	)
	var (
		mu       sync.Mutex
		putErrs  = map[string]int{} // why writes ended up pending, for the log
		ops      []porcupine.Operation
		okTimes  []time.Time // when a client operation succeeded, for the availability check
		start    = time.Now()
		nowT     = func() int64 { return int64(time.Since(start)) }
		stop     = make(chan struct{})
		clientWG sync.WaitGroup
	)
	record := func(c int, in drillOp, out string, call, ret int64) {
		mu.Lock()
		ops = append(ops, porcupine.Operation{ClientId: c, Input: in, Output: out, Call: call, Return: ret})
		mu.Unlock()
	}
	for c := 0; c < clients; c++ {
		cl, err := client.DialAny(addrs...)
		if err != nil {
			t.Fatal(err)
		}
		clientWG.Add(1)
		go func(c int, cl *client.Client) {
			defer clientWG.Done()
			defer cl.Close()
			rng := rand.New(rand.NewSource(int64(c) + 1))
			for seq := 0; ; seq++ {
				select {
				case <-stop:
					return
				default:
				}
				key := fmt.Sprintf("k%d", rng.Intn(keys))
				ctx, cancel := context.WithTimeout(context.Background(), opTime)
				call := nowT()
				failed := false
				if rng.Intn(2) == 0 {
					val := fmt.Sprintf("c%d-%d", c, seq) // unique, so it can commit at most once
					err := cl.Put(ctx, []byte(key), []byte(val))
					ret := nowT()
					if err == nil {
						record(c, drillOp{"put", key, val}, "", call, ret)
						mu.Lock()
						okTimes = append(okTimes, time.Now())
						mu.Unlock()
					} else {
						// The client never learned whether it committed: a
						// pending write, which may land anywhere after its
						// call or not at all.
						failed = true
						record(c, drillOp{"put", key, val}, "", call, pending)
						mu.Lock()
						putErrs[fmt.Sprintf("%s after %s", status.Code(err), time.Duration(ret-call).Round(10*time.Millisecond))]++
						mu.Unlock()
					}
				} else {
					v, found, err := cl.Get(ctx, []byte(key))
					ret := nowT()
					failed = err != nil
					if err == nil { // a failed read changed nothing and is not recorded
						out := ""
						if found {
							out = string(v)
						}
						record(c, drillOp{"get", key, ""}, out, call, ret)
						mu.Lock()
						okTimes = append(okTimes, time.Now())
						mu.Unlock()
					}
				}
				cancel()
				// A failed write is recorded as pending, and every pending
				// write widens the search porcupine has to do. During failover
				// a client's connection is briefly down and each retry would
				// fail instantly, so a client that retried every 10ms would
				// mint hundreds of them. Backing off after a failure keeps
				// the history checkable without weakening what is asserted:
				// a failed write is still never assumed to have not happened.
				if failed {
					time.Sleep(failBackoff)
				} else {
					time.Sleep(10 * time.Millisecond)
				}
			}
		}(c, cl)
	}

	// --- the drill: kill the leading node, restore it, then the next ---
	type outage struct{ from, to time.Time }
	var outages []outage
	for round := 1; round <= 2; round++ {
		time.Sleep(2500 * time.Millisecond) // steady state under load
		victim := leaderNode(t, specs, alive)
		t.Logf("round %d: killing %s (leads the most partitions)", round, specs[victim].Addr)
		from := time.Now()
		if err := sup.Kill(specs[victim].ID); err != nil {
			t.Fatal(err)
		}
		alive[victim] = false

		time.Sleep(3 * time.Second) // run degraded: two of three nodes up

		t.Logf("round %d: restarting %s", round, specs[victim].Addr)
		if err := sup.Start(specs[victim].ID); err != nil {
			t.Fatal(err)
		}
		alive[victim] = true
		outages = append(outages, outage{from, time.Now()})
	}
	time.Sleep(3 * time.Second) // let the restarted node settle under load
	close(stop)
	clientWG.Wait()

	// Final sequential read of every key, after quiescence: the cluster must
	// converge on a value consistent with everything before it.
	final, err := client.DialAny(addrs...)
	if err != nil {
		t.Fatal(err)
	}
	defer final.Close()
	for k := 0; k < keys; k++ {
		key := fmt.Sprintf("k%d", k)
		var v []byte
		var found bool
		eventually(t, 20*time.Second, "final read of "+key, func() error {
			ctx, cancel := context.WithTimeout(context.Background(), opTime)
			defer cancel()
			var err error
			call := nowT()
			v, found, err = final.Get(ctx, []byte(key))
			if err == nil {
				out := ""
				if found {
					out = string(v)
				}
				record(99, drillOp{"get", key, ""}, out, call, nowT())
			}
			return err
		})
	}

	// --- verdicts ---
	mu.Lock()
	history := append([]porcupine.Operation(nil), ops...)
	times := append([]time.Time(nil), okTimes...)
	mu.Unlock()

	nPending := 0
	for _, op := range history {
		if op.Return == pending {
			nPending++
		}
	}
	t.Logf("history: %d operations, %d of them pending (outcome unknown)", len(history), nPending)
	mu.Lock()
	t.Logf("pending writes by error: %v", putErrs)
	mu.Unlock()

	// 1. It kept serving: during each outage, with one node down, operations
	// still succeeded, and the cluster was never silent for long.
	for i, o := range outages {
		n := 0
		for _, tm := range times {
			if tm.After(o.from) && tm.Before(o.to) {
				n++
			}
		}
		t.Logf("outage %d (%s): %d successful operations while a node was down", i+1, o.to.Sub(o.from).Round(time.Millisecond), n)
		if n == 0 {
			t.Errorf("outage %d: no operation succeeded while one node was down; a 3-node cluster must survive losing one", i+1)
		}
	}
	// Completion times are appended by several clients, so order them first.
	sorted := append([]time.Time(nil), times...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Before(sorted[j]) })
	var longest time.Duration
	for i := 1; i < len(sorted); i++ {
		if g := sorted[i].Sub(sorted[i-1]); g > longest {
			longest = g
		}
	}
	t.Logf("longest stretch with no successful operation: %s", longest.Round(time.Millisecond))
	if longest > 10*time.Second {
		t.Errorf("cluster went %s without serving anything", longest)
	}

	// 2. Everything that happened is consistent with one linearizable register
	// per key.
	res, info := porcupine.CheckOperationsVerbose(drillModel, history, 30*time.Second)
	switch res {
	case porcupine.Ok:
	case porcupine.Illegal:
		f, err := os.CreateTemp("", "lodestone-drill-*.html")
		if err == nil {
			porcupine.Visualize(drillModel, info, f)
			f.Close()
			t.Logf("visualization of the violating history: %s", f.Name())
		}
		t.Fatal("history is NOT linearizable after killing and restarting nodes")
	case porcupine.Unknown:
		t.Fatal("porcupine timed out checking the history")
	}
}

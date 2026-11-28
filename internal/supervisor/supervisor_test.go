package supervisor

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// fakeProc is a controllable stand-in for an OS process.
type fakeProc struct {
	pid        int
	done       chan struct{}
	once       sync.Once
	err        error
	ignoreTerm bool // models a process that does not honor SIGTERM
	killed     bool
	terminated bool
	mu         sync.Mutex
}

func newFakeProc(pid int) *fakeProc { return &fakeProc{pid: pid, done: make(chan struct{})} }

func (p *fakeProc) PID() int              { return p.pid }
func (p *fakeProc) Done() <-chan struct{} { return p.done }
func (p *fakeProc) Err() error            { return p.err }

func (p *fakeProc) exit(err error) { p.once.Do(func() { p.err = err; close(p.done) }) }

func (p *fakeProc) Kill() error {
	p.mu.Lock()
	p.killed = true
	p.mu.Unlock()
	p.exit(errors.New("signal: killed"))
	return nil
}

func (p *fakeProc) Terminate() error {
	p.mu.Lock()
	p.terminated = true
	p.mu.Unlock()
	if !p.ignoreTerm {
		p.exit(nil)
	}
	return nil
}

// fakeLauncher records every launch and the restart flag it was given.
type fakeLauncher struct {
	mu       sync.Mutex
	procs    []*fakeProc
	restarts []bool
	fail     error
	ignore   bool
}

func (l *fakeLauncher) launch(spec NodeSpec, restart bool) (Process, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.fail != nil {
		return nil, l.fail
	}
	p := newFakeProc(1000 + len(l.procs))
	p.ignoreTerm = l.ignore
	l.procs = append(l.procs, p)
	l.restarts = append(l.restarts, restart)
	return p, nil
}

func (l *fakeLauncher) last() *fakeProc {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.procs[len(l.procs)-1]
}

func specs(n int) []NodeSpec {
	out := make([]NodeSpec, n)
	for i := range out {
		addr := fmt.Sprintf("127.0.0.1:%d", 7601+i)
		out[i] = NodeSpec{ID: addr, Addr: addr, Dir: fmt.Sprintf("/data/n%d", i+1)}
	}
	return out
}

func stateOf(t *testing.T, s *Supervisor, id string) Status {
	t.Helper()
	for _, st := range s.Status() {
		if st.ID == id {
			return st
		}
	}
	t.Fatalf("no status for %q", id)
	return Status{}
}

func waitState(t *testing.T, s *Supervisor, id string, want State) Status {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if st := stateOf(t, s, id); st.State == want {
			return st
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("node %q never reached %q; is %q", id, want, stateOf(t, s, id).State)
	return Status{}
}

func TestNodesStartStopped(t *testing.T) {
	sp := specs(3)
	s := New((&fakeLauncher{}).launch, sp)
	st := s.Status()
	if len(st) != 3 {
		t.Fatalf("got %d statuses, want 3", len(st))
	}
	for i, x := range st {
		if x.ID != sp[i].ID || x.State != StateStopped || x.Starts != 0 {
			t.Fatalf("status[%d] = %+v, want stopped/0 starts in spec order", i, x)
		}
	}
}

func TestStartKillRestartLifecycle(t *testing.T) {
	l := &fakeLauncher{}
	sp := specs(2)
	s := New(l.launch, sp)
	id := sp[0].ID

	if err := s.Start(id); err != nil {
		t.Fatal(err)
	}
	st := stateOf(t, s, id)
	if st.State != StateRunning || st.Starts != 1 || st.PID != 1000 {
		t.Fatalf("after Start: %+v", st)
	}
	if st.StartedAt.IsZero() {
		t.Fatal("StartedAt not set")
	}

	if err := s.Kill(id); err != nil {
		t.Fatal(err)
	}
	// Kill must not return before the state is recorded.
	st = stateOf(t, s, id)
	if st.State != StateKilled || st.PID != 0 || st.ExitedAt.IsZero() {
		t.Fatalf("after Kill: %+v, want killed, no pid, exit time set", st)
	}
	if !l.procs[0].killed {
		t.Fatal("Kill did not SIGKILL the process")
	}

	if err := s.Start(id); err != nil {
		t.Fatal(err)
	}
	st = stateOf(t, s, id)
	if st.State != StateRunning || st.Starts != 2 || st.PID != 1001 {
		t.Fatalf("after restart: %+v", st)
	}
	if got := l.restarts; len(got) != 2 || got[0] || !got[1] {
		t.Fatalf("restart flags = %v, want [false true]: only relaunches are restarts", got)
	}
	// The other node was never touched.
	if other := stateOf(t, s, sp[1].ID); other.State != StateStopped {
		t.Fatalf("untouched node is %+v", other)
	}
}

func TestStateErrors(t *testing.T) {
	l := &fakeLauncher{}
	sp := specs(1)
	s := New(l.launch, sp)

	if err := s.Start("nope"); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("Start unknown = %v", err)
	}
	if err := s.Kill("nope"); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("Kill unknown = %v", err)
	}
	if err := s.Kill(sp[0].ID); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Kill never-started = %v, want ErrNotRunning", err)
	}
	s.Start(sp[0].ID)
	if err := s.Start(sp[0].ID); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("double Start = %v, want ErrAlreadyRunning", err)
	}
	if len(l.procs) != 1 {
		t.Fatalf("double Start launched %d processes, want 1", len(l.procs))
	}
	s.Kill(sp[0].ID)
	if err := s.Kill(sp[0].ID); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("double Kill = %v, want ErrNotRunning", err)
	}
}

func TestCrashIsDistinguishedFromKill(t *testing.T) {
	l := &fakeLauncher{}
	sp := specs(1)
	s := New(l.launch, sp)
	s.Start(sp[0].ID)

	l.last().exit(errors.New("exit status 2")) // the node dies by itself

	st := waitState(t, s, sp[0].ID, StateCrashed)
	if st.LastError != "exit status 2" || st.PID != 0 {
		t.Fatalf("crashed status = %+v", st)
	}
	// A crashed node stays down: nothing restarts it behind the operator's back.
	time.Sleep(50 * time.Millisecond)
	if len(l.procs) != 1 {
		t.Fatalf("supervisor relaunched a crashed node (%d launches)", len(l.procs))
	}
	// And it can be brought back.
	if err := s.Start(sp[0].ID); err != nil {
		t.Fatal(err)
	}
	if st := stateOf(t, s, sp[0].ID); st.State != StateRunning || st.LastError != "" {
		t.Fatalf("after restart: %+v, want running with the old error cleared", st)
	}
}

func TestCleanExitWithoutErrorStillRecordsCrash(t *testing.T) {
	l := &fakeLauncher{}
	sp := specs(1)
	s := New(l.launch, sp)
	s.Start(sp[0].ID)
	l.last().exit(nil) // exits 0 without being asked
	if st := waitState(t, s, sp[0].ID, StateCrashed); st.LastError == "" {
		t.Fatal("an unrequested exit should say why it counts as a crash")
	}
}

func TestLaunchFailureKeepsNodeDown(t *testing.T) {
	l := &fakeLauncher{fail: errors.New("no such binary")}
	sp := specs(1)
	s := New(l.launch, sp)

	if err := s.Start(sp[0].ID); err == nil {
		t.Fatal("Start should fail when the launcher fails")
	}
	st := stateOf(t, s, sp[0].ID)
	if st.State != StateStopped || st.Starts != 0 || st.LastError != "no such binary" {
		t.Fatalf("after failed launch: %+v", st)
	}
	// A later successful start is still a first launch, not a restart.
	l.fail = nil
	if err := s.Start(sp[0].ID); err != nil {
		t.Fatal(err)
	}
	if l.restarts[0] {
		t.Fatal("first successful launch was flagged as a restart")
	}
}

// TestStaleWatcherCannotClobberRestart kills and restarts a node in a tight
// loop; every iteration must end with the node running the new process, never
// marked dead by the previous run's late exit notification.
func TestStaleWatcherCannotClobberRestart(t *testing.T) {
	l := &fakeLauncher{}
	sp := specs(1)
	s := New(l.launch, sp)
	id := sp[0].ID
	for i := 0; i < 200; i++ {
		if err := s.Start(id); err != nil {
			t.Fatalf("iter %d start: %v", i, err)
		}
		if err := s.Kill(id); err != nil {
			t.Fatalf("iter %d kill: %v", i, err)
		}
	}
	if err := s.Start(id); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond) // let any straggling watcher run
	if st := stateOf(t, s, id); st.State != StateRunning || st.Starts != 201 {
		t.Fatalf("final status %+v, want running after 201 starts", st)
	}
}

func TestConcurrentOperationsAreSafe(t *testing.T) {
	l := &fakeLauncher{}
	sp := specs(3)
	s := New(l.launch, sp)
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			id := sp[w%3].ID
			for i := 0; i < 100; i++ {
				s.Start(id) // errors (already running) are expected under contention
				s.Status()
				s.Kill(id)
			}
		}(w)
	}
	wg.Wait()
	s.Shutdown(time.Second)
	for _, st := range s.Status() {
		if st.State == StateRunning {
			t.Fatalf("%q still running after Shutdown", st.ID)
		}
	}
}

func TestShutdownTerminatesGracefully(t *testing.T) {
	l := &fakeLauncher{}
	sp := specs(3)
	s := New(l.launch, sp)
	s.Start(sp[0].ID)
	s.Start(sp[1].ID) // third left stopped

	s.Shutdown(time.Second)

	for _, p := range l.procs {
		if !p.terminated || p.killed {
			t.Fatalf("proc %d terminated=%v killed=%v, want a clean SIGTERM and no kill", p.pid, p.terminated, p.killed)
		}
	}
	for _, i := range []int{0, 1} {
		if st := stateOf(t, s, sp[i].ID); st.State != StateKilled {
			t.Fatalf("node %d is %q after Shutdown", i, st.State)
		}
	}
	if st := stateOf(t, s, sp[2].ID); st.State != StateStopped {
		t.Fatalf("never-started node became %q", st.State)
	}
}

func TestShutdownEscalatesToKill(t *testing.T) {
	l := &fakeLauncher{ignore: true} // every process ignores SIGTERM
	sp := specs(3)
	s := New(l.launch, sp)
	for _, x := range sp {
		s.Start(x.ID)
	}

	start := time.Now()
	s.Shutdown(100 * time.Millisecond)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Shutdown took %s; the grace period should bound it", d)
	}
	for i, p := range l.procs {
		if !p.killed {
			t.Fatalf("proc %d ignored SIGTERM and was never killed — only the first straggler must not be the only one escalated", i)
		}
	}
	for _, st := range s.Status() {
		if st.State != StateKilled {
			t.Fatalf("%q is %q after Shutdown", st.ID, st.State)
		}
	}
}

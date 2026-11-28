// Package supervisor starts, kills and restarts the OS processes that make up
// a local Lodestone cluster, and reports what each one is doing.
//
// A cluster node is a plain `lodestone cluster` process; nothing in the
// database owns its lifecycle. The supervisor is that owner, so a console (or
// a test) can crash a node on demand and bring it back — the same fault the
// chaos tests inject in simulation, but against real processes.
//
// The supervisor never restarts a node on its own. A node that dies stays down
// until Start is called, because the point is to let a person (or a drill)
// decide when the cluster gets it back.
package supervisor

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// NodeSpec identifies one node the supervisor manages.
type NodeSpec struct {
	ID   string // stable identifier; by convention the node's address
	Addr string // host:port the node serves on
	Dir  string // the node's data directory
}

// Process is a running child. It is the seam that lets tests substitute a
// fake for a real OS process.
type Process interface {
	// PID is the OS process id, or 0 for a fake.
	PID() int
	// Terminate asks the process to shut down cleanly (SIGTERM).
	Terminate() error
	// Kill ends the process immediately and uncleanly (SIGKILL), the way a
	// crash or power loss would.
	Kill() error
	// Done is closed once the process has exited.
	Done() <-chan struct{}
	// Err is the exit error. It is only valid after Done is closed.
	Err() error
}

// LaunchFunc starts a process for a node. restart is false for a node's first
// launch under this supervisor and true for every later one, so the launcher
// can pass cluster-formation flags the first time and rejoin flags after.
type LaunchFunc func(spec NodeSpec, restart bool) (Process, error)

// State is where a node is in its lifecycle.
type State string

const (
	StateStopped State = "stopped" // never started
	StateRunning State = "running"
	StateKilled  State = "killed"  // ended by Kill or Terminate through the supervisor
	StateCrashed State = "crashed" // exited on its own
)

// Status is a point-in-time view of one node.
type Status struct {
	ID        string    `json:"id"`
	Addr      string    `json:"addr"`
	State     State     `json:"state"`
	PID       int       `json:"pid,omitempty"`
	Starts    int       `json:"starts"`
	StartedAt time.Time `json:"startedAt,omitempty"`
	ExitedAt  time.Time `json:"exitedAt,omitempty"`
	LastError string    `json:"lastError,omitempty"`
}

var (
	ErrUnknownNode    = errors.New("supervisor: unknown node")
	ErrAlreadyRunning = errors.New("supervisor: node is already running")
	ErrNotRunning     = errors.New("supervisor: node is not running")
)

// killTimeout bounds how long Kill waits for the OS to reap a SIGKILLed
// process. A kill that does not land in this long means something is badly
// wrong, and the caller should hear about it rather than hang.
const killTimeout = 5 * time.Second

type node struct {
	spec NodeSpec

	proc     Process
	exited   chan struct{} // closed once the watcher has recorded this run's exit
	gen      int           // identifies the current run, so a stale watcher cannot overwrite a newer one
	stopping bool          // we asked this run to end; distinguishes killed from crashed

	state     State
	starts    int
	startedAt time.Time
	exitedAt  time.Time
	lastErr   string
}

// Supervisor owns a fixed set of nodes.
type Supervisor struct {
	launch LaunchFunc
	now    func() time.Time

	mu    sync.Mutex
	nodes map[string]*node
	order []string // spec order, for stable Status output
	wg    sync.WaitGroup
}

// New returns a supervisor for specs. Nothing is started until Start.
func New(launch LaunchFunc, specs []NodeSpec) *Supervisor {
	s := &Supervisor{launch: launch, now: time.Now, nodes: map[string]*node{}}
	for _, sp := range specs {
		s.nodes[sp.ID] = &node{spec: sp, state: StateStopped}
		s.order = append(s.order, sp.ID)
	}
	return s
}

// Start launches a node that is not currently running. Starting a node that
// was killed or crashed is a restart: the launcher is told so.
func (s *Supervisor) Start(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.nodes[id]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownNode, id)
	}
	if n.state == StateRunning {
		return fmt.Errorf("%w: %q", ErrAlreadyRunning, id)
	}
	proc, err := s.launch(n.spec, n.starts > 0)
	if err != nil {
		n.lastErr = err.Error()
		return fmt.Errorf("supervisor: launching %q: %w", id, err)
	}
	n.gen++
	n.proc = proc
	n.exited = make(chan struct{})
	n.stopping = false
	n.state = StateRunning
	n.starts++
	n.startedAt = s.now()
	n.lastErr = ""
	s.wg.Add(1)
	go s.watch(n, n.gen, proc, n.exited)
	return nil
}

// watch records a run's exit. It acts only if gen is still the node's current
// run; a restart in between would otherwise have its state clobbered.
func (s *Supervisor) watch(n *node, gen int, proc Process, exited chan struct{}) {
	defer s.wg.Done()
	<-proc.Done()
	err := proc.Err()

	s.mu.Lock()
	if n.gen == gen {
		n.proc = nil
		n.exitedAt = s.now()
		if n.stopping {
			n.state = StateKilled
		} else {
			n.state = StateCrashed
			if err != nil {
				n.lastErr = err.Error()
			} else {
				n.lastErr = "exited"
			}
		}
	}
	s.mu.Unlock()
	close(exited)
}

// Kill ends a running node immediately, as a crash would, and returns once the
// process is gone and its state recorded.
func (s *Supervisor) Kill(id string) error {
	return s.end(id, func(p Process) error { return p.Kill() }, killTimeout)
}

func (s *Supervisor) end(id string, signal func(Process) error, wait time.Duration) error {
	s.mu.Lock()
	n, ok := s.nodes[id]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("%w: %q", ErrUnknownNode, id)
	}
	if n.state != StateRunning {
		s.mu.Unlock()
		return fmt.Errorf("%w: %q", ErrNotRunning, id)
	}
	n.stopping = true
	proc, exited := n.proc, n.exited
	s.mu.Unlock()

	if err := signal(proc); err != nil {
		select {
		case <-proc.Done(): // it died on its own between the check and the signal
		default:
			return fmt.Errorf("supervisor: signalling %q: %w", id, err)
		}
	}
	select {
	case <-exited:
		return nil
	case <-time.After(wait):
		return fmt.Errorf("supervisor: %q did not exit within %s", id, wait)
	}
}

// Status returns every node's state, in the order the specs were given.
func (s *Supervisor) Status() []Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Status, 0, len(s.order))
	for _, id := range s.order {
		n := s.nodes[id]
		st := Status{
			ID: id, Addr: n.spec.Addr, State: n.state, Starts: n.starts,
			StartedAt: n.startedAt, ExitedAt: n.exitedAt, LastError: n.lastErr,
		}
		if n.proc != nil {
			st.PID = n.proc.PID()
		}
		out = append(out, st)
	}
	return out
}

// Shutdown asks every running node to terminate cleanly, waits up to grace for
// them, then kills any that remain. It returns once all processes have exited.
func (s *Supervisor) Shutdown(grace time.Duration) {
	s.mu.Lock()
	var running []*node
	for _, id := range s.order {
		n := s.nodes[id]
		if n.state == StateRunning {
			n.stopping = true
			running = append(running, n)
			_ = n.proc.Terminate() // a failed signal is handled by the kill below
		}
	}
	type run struct {
		proc   Process
		exited chan struct{}
	}
	runs := make([]run, len(running))
	for i, n := range running {
		runs[i] = run{n.proc, n.exited}
	}
	s.mu.Unlock()

	// One shared deadline for the whole grace period. Once it passes, every
	// process still standing is killed, not just the first one noticed.
	timer := time.NewTimer(grace)
	defer timer.Stop()
	expired := false
	for _, r := range runs {
		if !expired {
			select {
			case <-r.exited:
				continue
			case <-timer.C:
				expired = true
			}
		}
		_ = r.proc.Kill()
		select {
		case <-r.exited:
		case <-time.After(killTimeout):
		}
	}
	s.wg.Wait()
}

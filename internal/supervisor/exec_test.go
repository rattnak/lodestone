package supervisor

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestMain lets the test binary double as the child process: a launch that
// sets HELPER_MODE re-executes this binary into one of the behaviors below
// instead of running tests. That exercises real fork/exec/signal handling
// without depending on any external program.
func TestMain(m *testing.M) {
	switch os.Getenv("HELPER_MODE") {
	case "":
		os.Exit(m.Run())
	case "sleep":
		fmt.Println("helper up")
		time.Sleep(time.Minute)
	case "exit3":
		fmt.Fprintln(os.Stderr, "helper failing")
		os.Exit(3)
	}
	os.Exit(0)
}

func helperLauncher(t *testing.T, mode string) ExecLauncher {
	t.Helper()
	t.Setenv("HELPER_MODE", mode)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return ExecLauncher{
		Binary: exe,
		Args:   func(NodeSpec, bool) []string { return nil },
	}
}

func TestExecKillEndsRealProcess(t *testing.T) {
	l := helperLauncher(t, "sleep")
	sp := specs(1)
	s := New(l.Launch, sp)
	t.Cleanup(func() { s.Shutdown(time.Second) })

	if err := s.Start(sp[0].ID); err != nil {
		t.Fatal(err)
	}
	st := stateOf(t, s, sp[0].ID)
	if st.State != StateRunning || st.PID <= 0 {
		t.Fatalf("after Start: %+v, want a running process with a real pid", st)
	}
	pid := st.PID

	if err := s.Kill(sp[0].ID); err != nil {
		t.Fatal(err)
	}
	st = stateOf(t, s, sp[0].ID)
	if st.State != StateKilled {
		t.Fatalf("after Kill: %+v", st)
	}
	// The pid must really be gone: signal 0 probes existence without sending.
	if proc, _ := os.FindProcess(pid); proc.Signal(syscall.Signal(0)) == nil {
		t.Fatalf("pid %d still exists after Kill", pid)
	}

	// And the same node can be started again as a fresh process.
	if err := s.Start(sp[0].ID); err != nil {
		t.Fatal(err)
	}
	if st := stateOf(t, s, sp[0].ID); st.State != StateRunning || st.PID == pid || st.Starts != 2 {
		t.Fatalf("after restart: %+v (old pid %d)", st, pid)
	}
}

func TestExecShutdownTerminatesRealProcesses(t *testing.T) {
	l := helperLauncher(t, "sleep")
	sp := specs(3)
	s := New(l.Launch, sp)
	for _, x := range sp {
		if err := s.Start(x.ID); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	s.Shutdown(5 * time.Second)
	if d := time.Since(start); d > 4*time.Second {
		t.Fatalf("Shutdown took %s; SIGTERM should end the helpers immediately", d)
	}
	for _, st := range s.Status() {
		if st.State != StateKilled {
			t.Fatalf("%q is %q after Shutdown", st.ID, st.State)
		}
	}
}

func TestExecDetectsRealCrash(t *testing.T) {
	l := helperLauncher(t, "exit3")
	sp := specs(1)
	s := New(l.Launch, sp)
	if err := s.Start(sp[0].ID); err != nil {
		t.Fatal(err)
	}
	st := waitState(t, s, sp[0].ID, StateCrashed)
	if !strings.Contains(st.LastError, "exit status 3") {
		t.Fatalf("LastError = %q, want the real exit status", st.LastError)
	}
}

func TestExecMissingBinaryFailsToStart(t *testing.T) {
	l := ExecLauncher{
		Binary: filepath.Join(t.TempDir(), "does-not-exist"),
		Args:   func(NodeSpec, bool) []string { return nil },
	}
	sp := specs(1)
	s := New(l.Launch, sp)
	if err := s.Start(sp[0].ID); err == nil {
		t.Fatal("Start should fail for a missing binary")
	}
	if st := stateOf(t, s, sp[0].ID); st.State != StateStopped || st.LastError == "" {
		t.Fatalf("status = %+v, want stopped with the launch error recorded", st)
	}
}

func TestExecPassesRestartFlagToArgs(t *testing.T) {
	l := helperLauncher(t, "exit3")
	var seen []bool
	l.Args = func(_ NodeSpec, restart bool) []string {
		seen = append(seen, restart)
		return nil
	}
	sp := specs(1)
	s := New(l.Launch, sp)
	s.Start(sp[0].ID)
	waitState(t, s, sp[0].ID, StateCrashed)
	s.Start(sp[0].ID)
	waitState(t, s, sp[0].ID, StateCrashed)
	if len(seen) != 2 || seen[0] || !seen[1] {
		t.Fatalf("restart flags = %v, want [false true]", seen)
	}
}

func TestExecWritesPerNodeLog(t *testing.T) {
	l := helperLauncher(t, "exit3")
	l.LogDir = filepath.Join(t.TempDir(), "logs") // does not exist yet
	sp := specs(2)
	s := New(l.Launch, sp)
	for _, x := range sp {
		s.Start(x.ID)
	}
	for _, x := range sp {
		waitState(t, s, x.ID, StateCrashed)
	}
	for _, x := range sp {
		b, err := os.ReadFile(filepath.Join(l.LogDir, logName(x.ID)))
		if err != nil {
			t.Fatalf("no log for %s: %v", x.ID, err)
		}
		if !strings.Contains(string(b), "helper failing") {
			t.Fatalf("log for %s = %q, want the child's stderr", x.ID, b)
		}
	}
	// Restarting appends rather than truncating.
	s.Start(sp[0].ID)
	waitState(t, s, sp[0].ID, StateCrashed)
	b, _ := os.ReadFile(filepath.Join(l.LogDir, logName(sp[0].ID)))
	if n := strings.Count(string(b), "helper failing"); n != 2 {
		t.Fatalf("log has %d entries after one restart, want 2 (append, not truncate)", n)
	}
}

func TestLogNameIsFileSafe(t *testing.T) {
	got := logName("127.0.0.1:7601")
	if got != "127.0.0.1_7601.log" {
		t.Fatalf("logName = %q", got)
	}
	if strings.ContainsAny(logName("a/b\\c:d"), `/\:`) {
		t.Fatal("logName left a path separator in the name")
	}
}

package supervisor

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
)

// ExecLauncher starts nodes as real child processes.
type ExecLauncher struct {
	// Binary is the executable to run.
	Binary string
	// Args builds the argument list for a node. restart is false on a node's
	// first launch and true afterwards, so a relaunched node can rejoin the
	// cluster it already belongs to instead of being told to found one.
	Args func(spec NodeSpec, restart bool) []string
	// LogDir, if set, receives one append-only log file per node holding the
	// process's stdout and stderr. If empty, output is discarded.
	LogDir string
}

// Launch implements LaunchFunc.
func (l ExecLauncher) Launch(spec NodeSpec, restart bool) (Process, error) {
	cmd := exec.Command(l.Binary, l.Args(spec, restart)...)

	var logf *os.File
	if l.LogDir != "" {
		if err := os.MkdirAll(l.LogDir, 0o755); err != nil {
			return nil, err
		}
		f, err := os.OpenFile(filepath.Join(l.LogDir, logName(spec.ID)),
			os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return nil, err
		}
		logf = f
		cmd.Stdout, cmd.Stderr = f, f
	}
	if err := cmd.Start(); err != nil {
		if logf != nil {
			logf.Close()
		}
		return nil, err
	}

	p := &execProcess{cmd: cmd, done: make(chan struct{})}
	go func() {
		p.err = cmd.Wait()
		if logf != nil {
			logf.Close()
		}
		close(p.done)
	}()
	return p, nil
}

// logName turns a node id such as "127.0.0.1:7601" into a safe file name.
func logName(id string) string {
	r := strings.NewReplacer(":", "_", "/", "_", "\\", "_")
	return r.Replace(id) + ".log"
}

type execProcess struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}

func (p *execProcess) PID() int { return p.cmd.Process.Pid }

func (p *execProcess) Terminate() error { return p.signal(syscall.SIGTERM) }

func (p *execProcess) Kill() error { return p.signal(syscall.SIGKILL) }

// signal delivers sig, treating "already exited" as success: the caller wanted
// the process gone, and it is.
func (p *execProcess) signal(sig syscall.Signal) error {
	select {
	case <-p.done:
		return nil
	default:
	}
	if err := p.cmd.Process.Signal(sig); err != nil && err != os.ErrProcessDone {
		return fmt.Errorf("signal %v: %w", sig, err)
	}
	return nil
}

func (p *execProcess) Done() <-chan struct{} { return p.done }

func (p *execProcess) Err() error { return p.err }

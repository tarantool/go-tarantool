// Package process runs one operating system process of a test cluster and
// keeps its output in a file.
package process

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
)

// Opts describes a process to start.
type Opts struct {
	// Path is the path to the executable. A bare name is looked up in PATH of
	// the current process. A relative path is relative to the current
	// directory, not to Dir.
	Path string
	// Args are the arguments without the executable name.
	Args []string
	// Dir is the working directory.
	Dir string
	// Env is the complete environment of the process. Nothing is inherited, so
	// a nil Env is an empty environment.
	Env []string
	// Log receives both stdout and stderr. It is required.
	Log *Log
}

// Process is a started process. Its methods are safe for concurrent use.
//
// On Linux the kernel kills the process when the current one dies for any
// reason. On other systems the process may outlive a crashed test binary.
// Children of the process are not tracked.
type Process struct {
	cmd  *exec.Cmd
	done chan struct{}
	// err is written before done is closed and must be read only after that.
	err error
}

// Start starts a process. Its stdin is always the null device: Tarantool
// turns into an interactive console and hangs on an inherited open stdin.
func Start(opts Opts) (*Process, error) {
	if opts.Log == nil {
		return nil, errors.New("failed to start a process: no log")
	}

	path, err := exec.LookPath(opts.Path)
	if err != nil {
		return nil, fmt.Errorf("failed to find an executable: %w", err)
	}

	// The kernel would resolve a relative path against Dir.
	path, err = filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("failed to find an executable: %w", err)
	}

	cmd := exec.Command(path, opts.Args...)
	cmd.Dir = opts.Dir
	// A nil Env of exec.Cmd means the environment of the current process.
	cmd.Env = append([]string{}, opts.Env...)

	setKillOnExit(cmd)

	p := &Process{
		cmd:  cmd,
		done: make(chan struct{}),
	}

	err = opts.Log.withFile(func(file *os.File) error {
		// The file is passed as is, without a copying goroutine, so the output
		// survives a crash of the current process.
		cmd.Stdout = file
		cmd.Stderr = file

		started := make(chan error)
		go p.run(started)

		return <-started
	})
	if err != nil {
		return nil, fmt.Errorf("failed to start %s: %w", path, err)
	}

	return p, nil
}

// run starts the process, reports the result to started and waits for the
// exit.
//
// Linux sends the parent death signal when the thread that started the process
// exits, not the whole parent, see https://github.com/golang/go/issues/27505.
// The Go runtime ends a thread if a goroutine exits while locked to it, and it
// may be any goroutine that got the thread later. So the thread is reserved
// until the process exits. It costs nothing: waiting blocks a thread anyway.
func (p *Process) run(started chan<- error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	err := p.cmd.Start()
	started <- err

	if err != nil {
		return
	}

	p.err = p.cmd.Wait()
	close(p.done)
}

// Pid returns the process identifier.
func (p *Process) Pid() int {
	return p.cmd.Process.Pid
}

// Done returns a channel that is closed after the process has exited.
func (p *Process) Done() <-chan struct{} {
	return p.done
}

// Err returns the exit error. It is nil while the process is running and
// after a successful exit. A non-zero exit code and a death by a signal, the
// ones of Stop and Kill included, are reported as *exec.ExitError.
func (p *Process) Err() error {
	select {
	case <-p.done:
		return p.err
	default:
		return nil
	}
}

// Stop sends SIGTERM and waits for the exit. If ctx is done first, it kills
// the process, waits for the exit and returns an error. A paused process is
// resumed to let it handle the signal. It is a no-op for an exited process.
//
// The exit code does not affect the result, see Err. If SIGTERM can't be sent,
// as on Windows, the process is killed and an error is returned.
func (p *Process) Stop(ctx context.Context) error {
	err := p.signal(syscall.SIGTERM)
	if err == nil {
		// SIGTERM is already pending, so the process handles it right after it
		// is resumed. SIGCONT has no effect on a running process.
		err = p.signal(sigCont)
	}

	if err != nil && !errors.Is(err, os.ErrProcessDone) {
		return errors.Join(fmt.Errorf("failed to stop the process: %w", err), p.Kill())
	}

	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
	}

	// Both channels could be ready.
	select {
	case <-p.done:
		return nil
	default:
	}

	return errors.Join(
		fmt.Errorf("process %d has not exited after SIGTERM and is killed: %w",
			p.Pid(), ctx.Err()),
		p.Kill())
}

// Kill sends SIGKILL and waits for the exit. It is a no-op for an exited
// process.
func (p *Process) Kill() error {
	err := p.signal(os.Kill)
	if err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("failed to kill the process: %w", err)
	}

	<-p.done

	return nil
}

// Pause stops the process with SIGSTOP. Its sockets stay open. It returns an
// error that wraps os.ErrProcessDone if the process has exited.
func (p *Process) Pause() error {
	if err := p.signal(sigStop); err != nil {
		return fmt.Errorf("failed to pause the process: %w", err)
	}

	return nil
}

// Resume continues a paused process with SIGCONT. It returns an error that
// wraps os.ErrProcessDone if the process has exited.
func (p *Process) Resume() error {
	if err := p.signal(sigCont); err != nil {
		return fmt.Errorf("failed to resume the process: %w", err)
	}

	return nil
}

// signal sends a signal. os.Process synchronizes it with the reaping of the
// process, so the signal never goes to another process with a reused pid.
func (p *Process) signal(sig os.Signal) error {
	return p.cmd.Process.Signal(sig)
}

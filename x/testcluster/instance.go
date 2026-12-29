package testcluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/process"
	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
)

const (
	// stopTimeout is a value for Cluster.stopTimeout.
	stopTimeout = 15 * time.Second
	// tailLines is the number of lines in LogTail.
	tailLines = 50
	// rawTailLines is the number of lines LogTail looks through. A traceback
	// of a failed require has a line per each path that was tried, about two
	// hundred.
	rawTailLines = 1000
	// restartConnectTimeout is a value for replication_connect_timeout.
	restartConnectTimeout = "0.5"
)

// searchLineRe matches a line about a path in an error of require.
var searchLineRe = regexp.MustCompile(`^\s+no (file|field) `)

// Paths are the locations of the files of an instance.
type Paths struct {
	// Dir is the working directory of the instance.
	Dir string
	// Log is a file with the output of all the runs.
	Log string
	// Snap is a directory with snapshots.
	Snap string
	// WAL is a directory with xlogs.
	WAL string
	// Vinyl is a directory with vinyl files.
	Vinyl string
	// Socket is a unix socket for clients.
	Socket string
}

// state is what the test wants from an instance.
type state int

const (
	stateStopped state = iota
	stateRunning
	statePaused
)

func (s state) String() string {
	return [...]string{"stopped", "running", "paused"}[s]
}

// Instance is a Tarantool instance of a cluster. Its methods are safe for
// concurrent use.
type Instance struct {
	cluster    *Cluster
	name       string
	replicaset string
	binary     string
	version    version
	paths      topology.Paths

	// mu protects the fields below. It is not held while waiting.
	mu    sync.Mutex
	state state
	proc  *process.Process
	// exitRecorded is closed when the exit of proc is in the journal.
	exitRecorded <-chan struct{}

	log  *process.Log
	runs int
	// crashes are the exits that the test has not asked for and has handled by
	// a stop or by a restart after that.
	crashes []*exitError
	// logPos is a position in the log WaitLog continues from.
	logPos int64
}

// Name returns the name of the instance.
func (i *Instance) Name() string {
	return i.name
}

// Address returns an address for tarantool.NetDialer.
func (i *Instance) Address() string {
	return "unix://" + i.paths.Socket
}

// Dialer returns a dialer that connects as a service user with the role super.
// To connect as another user, use tarantool.NetDialer with Address.
func (i *Instance) Dialer() tarantool.Dialer {
	return tarantool.NetDialer{
		Address:  i.Address(),
		User:     i.cluster.params.User,
		Password: i.cluster.params.Password,
	}
}

// Paths returns the locations of the files. The files are available after a
// stop too, until the cluster is closed.
func (i *Instance) Paths() Paths {
	return Paths(i.paths)
}

// Eval runs Lua code on the instance as the service user, in a new
// connection. On a paused instance it blocks until ctx is done.
func (i *Instance) Eval(ctx context.Context, code string, args ...any) ([]any, error) {
	var res []any
	if err := i.evalTyped(ctx, &res, code, args...); err != nil {
		return nil, err
	}

	return res, nil
}

// evalTyped is Eval that decodes the result, an array, into res.
func (i *Instance) evalTyped(ctx context.Context, res any, code string, args ...any) error {
	i.mu.Lock()
	stopped := i.state == stateStopped
	i.mu.Unlock()

	if stopped {
		return fmt.Errorf("instance %s is stopped", i.name)
	}

	conn, err := tarantool.Connect(ctx, i.Dialer(), tarantool.Opts{SkipSchema: true})
	if err != nil {
		return i.evalError(err)
	}
	defer func() { _ = conn.Close() }()

	if args == nil {
		args = []any{}
	}

	if err := conn.Do(tarantool.NewEvalRequest(code).Args(args).Context(ctx)).
		GetTyped(res); err != nil {
		return i.evalError(err)
	}

	return nil
}

func (i *Instance) evalError(err error) error {
	if crash := i.crash(); crash != nil {
		return crash
	}

	return fmt.Errorf("instance %s: %w", i.name, err)
}

// Stop stops the instance with SIGTERM and waits for the exit. If the instance
// is still running when ctx is done or after 15 seconds, it is killed and an
// error is returned. A paused instance is resumed to handle the signal. It is
// a no-op for a stopped instance.
//
// If the instance has already exited on its own, Stop returns an error about
// that. The exit is considered handled from now on: the instance is stopped,
// and Close and Run do not complain about it.
func (i *Instance) Stop(ctx context.Context) error {
	return i.haltError(i.terminate(ctx))
}

// Kill kills the instance with SIGKILL and waits for the exit. Otherwise, it
// is the same as Stop.
func (i *Instance) Kill() error {
	return i.haltError(i.halt("kill", (*process.Process).Kill))
}

func (i *Instance) terminate(ctx context.Context) (*exitError, error) {
	return i.halt("stop", func(p *process.Process) error {
		ctx, cancel := context.WithTimeout(ctx, i.cluster.stopTimeout)
		defer cancel()

		return p.Stop(ctx)
	})
}

// halt stops the process. It also returns an error about an exit of the
// process before that. The name is for the journal.
func (i *Instance) halt(name string, stop func(p *process.Process) error) (*exitError, error) {
	i.mu.Lock()
	proc := i.proc
	crash := i.crashLocked()
	if crash != nil {
		i.crashes = append(i.crashes, crash)
	}
	// It is set before the signal, so the exit is never taken for a crash.
	i.state = stateStopped
	run, exitRecorded := i.runs, i.exitRecorded
	i.mu.Unlock()

	var err error
	if proc != nil {
		if !hasExited(proc) {
			i.cluster.journal.add(event{Event: name, Instance: i.name, Run: run})
		}
		err = stop(proc)
		if hasExited(proc) {
			// The next event must not get ahead of the exit.
			<-exitRecorded
		}
	}
	if err != nil {
		err = fmt.Errorf("instance %s: %w", i.name, err)
	}

	return crash, err
}

// haltError makes one error from a result of halt.
func (i *Instance) haltError(crash *exitError, err error) error {
	if err != nil {
		return err
	}

	if crash != nil {
		return fmt.Errorf("%w%s", crash, i.logSection())
	}

	return nil
}

// Pause suspends the instance with SIGSTOP: connections stay open, but nothing
// is answered. Conditions of Wait skip a paused instance.
func (i *Instance) Pause() error {
	i.mu.Lock()
	defer i.mu.Unlock()

	if crash := i.crashLocked(); crash != nil {
		return crash
	}
	if i.state == stateStopped {
		return fmt.Errorf("instance %s is stopped", i.name)
	}

	if err := i.proc.Pause(); err != nil {
		return fmt.Errorf("instance %s: %w", i.name, err)
	}
	i.state = statePaused
	i.cluster.journal.add(event{Event: "pause", Instance: i.name, Run: i.runs})

	return nil
}

// Resume continues a paused instance. It is a no-op for a running one.
func (i *Instance) Resume() error {
	i.mu.Lock()
	defer i.mu.Unlock()

	if crash := i.crashLocked(); crash != nil {
		return crash
	}
	if i.state == stateStopped {
		return fmt.Errorf("instance %s is stopped", i.name)
	}

	if err := i.proc.Resume(); err != nil {
		return fmt.Errorf("instance %s: %w", i.name, err)
	}
	i.state = stateRunning
	i.cluster.journal.add(event{Event: "resume", Instance: i.name, Run: i.runs})

	return nil
}

// Restart stops the instance as Stop does, unless it is already stopped, and
// starts it again with the same data. An exit of the instance on its own is
// handled by that and is not an error. It returns when the default readiness of
// Cluster.Start holds for this instance, or an error after
// Spec.StartTimeout.
//
// Peers that are stopped, paused or have crashed do not affect the readiness.
// The running ones may need another second to reconnect to this instance: use
// Cluster.Wait to wait for that.
//
// An instance normally waits for unavailable peers for
// replication_connect_timeout, 30 seconds by default. That is needed for the
// first start, but it makes any restart without a peer slow. So a start with
// existing data uses 0.5 seconds, unless Spec sets the option.
func (i *Instance) Restart(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, i.cluster.timeout)
	defer cancel()

	if !i.hasStarted() {
		// Its files may not exist yet.
		return fmt.Errorf("failed to restart instance %s: it has not been started, "+
			"use Cluster.Start", i.name)
	}

	if _, err := i.terminate(ctx); err != nil {
		return fmt.Errorf("failed to restart: %w", err)
	}

	if err := i.start(); err != nil {
		return fmt.Errorf("failed to restart: %w", err)
	}

	err := i.cluster.wait(ctx, []*Instance{i}, func(ctx context.Context, _ *Cluster) error {
		if i.currentState() == stateStopped {
			return &permanentError{fmt.Errorf("instance %s is stopped", i.name)}
		}
		return i.ready(ctx)
	})
	if err != nil {
		err = fmt.Errorf("failed to restart instance %s: %w", i.name, err)
		i.cluster.fail("restart_failed", err)
		return i.cluster.withLogs(err)
	}

	i.cluster.journal.add(event{Event: "ready", Instance: i.name})

	return nil
}

// Wipe deletes snapshots, xlogs and vinyl files. The next Restart makes the
// instance join its replicaset again. The instance must be stopped.
func (i *Instance) Wipe() error {
	i.mu.Lock()
	defer i.mu.Unlock()

	// The process of a stopped instance may be still exiting.
	if i.state != stateStopped || i.proc != nil && !hasExited(i.proc) {
		return fmt.Errorf("failed to wipe instance %s: it is not stopped", i.name)
	}

	i.cluster.journal.add(event{Event: "wipe", Instance: i.name})

	if err := i.removeData(); err != nil {
		return fmt.Errorf("failed to wipe instance %s: %w", i.name, err)
	}

	return nil
}

func (i *Instance) removeData() error {
	var errs []error
	for _, dir := range []string{i.paths.Snap, i.paths.WAL, i.paths.Vinyl} {
		errs = append(errs, os.RemoveAll(dir))
	}

	return errors.Join(errs...)
}

// WaitLog waits until the instance logs a line that matches re. It searches
// from the beginning of the current run, and each call continues after the
// line found by the previous one. It fails if the instance has exited and
// there is no such line.
func (i *Instance) WaitLog(ctx context.Context, re *regexp.Regexp) error {
	i.mu.Lock()
	proc, log, pos, run := i.proc, i.log, i.logPos, i.runs
	i.mu.Unlock()

	if proc == nil {
		return fmt.Errorf("instance %s has not been started", i.name)
	}

	_, next, err := log.Wait(ctx, re, pos, proc.Done())
	if err != nil {
		return fmt.Errorf("instance %s: %w%s", i.name, err, i.logSection())
	}

	i.mu.Lock()
	defer i.mu.Unlock()

	if i.runs == run {
		i.logPos = max(i.logPos, next)
	}

	return nil
}

// LogTail returns the last lines of the log, up to 50. Lists of the paths
// where a missing Lua module was searched for are omitted.
func (i *Instance) LogTail() string {
	i.mu.Lock()
	log := i.log
	i.mu.Unlock()

	if log == nil {
		return ""
	}

	lines := strings.Split(log.Tail(rawTailLines), "\n")
	lines = slices.DeleteFunc(lines, searchLineRe.MatchString)

	return strings.Join(lines[max(len(lines)-tailLines, 0):], "\n")
}

// logSection returns the tail of the log as a part of an error message.
func (i *Instance) logSection() string {
	return fmt.Sprintf("\n--- The end of the log of %s (%s):\n%s", i.name, i.paths.Log, i.LogTail())
}

// start starts the process and does not wait for the readiness.
func (i *Instance) start() error {
	i.mu.Lock()
	defer i.mu.Unlock()

	// Close sets the flag first and stops the instances after that, so
	// a process can't be missed.
	if i.cluster.closed.Load() {
		return errors.New("the cluster is closed")
	}

	if i.proc != nil && !hasExited(i.proc) {
		return fmt.Errorf("instance %s is already running", i.name)
	}

	if i.log == nil {
		if err := os.MkdirAll(i.paths.Dir, 0o755); err != nil {
			return fmt.Errorf("instance %s: %w", i.name, err)
		}

		log, err := process.OpenLog(i.paths.Log)
		if err != nil {
			return fmt.Errorf("instance %s: %w", i.name, err)
		}
		i.log = log
	}

	mark := fmt.Sprintf("--- testcluster: run %d of %s, %s",
		i.runs+1, i.name, time.Now().Format(time.RFC3339Nano))
	env := i.cluster.instanceEnv(i)

	if !i.cluster.connectTimeoutSet() && hasSnapshot(i.paths.Snap) {
		// The variable works with both backends.
		value := "TT_REPLICATION_CONNECT_TIMEOUT=" + restartConnectTimeout
		env = append(slices.Clip(env), value)
		mark += ", " + value
	}

	if err := i.log.Mark(mark); err != nil {
		return fmt.Errorf("instance %s: %w", i.name, err)
	}

	pos, err := i.log.Size()
	if err != nil {
		return fmt.Errorf("instance %s: %w", i.name, err)
	}

	proc, err := process.Start(process.Opts{
		Path: i.binary,
		Args: i.cluster.instanceArgs(i.name),
		// Modules are looked for in the working directory and in its parents, even
		// before box.cfg changes it to the same one.
		Dir: i.paths.Dir,
		Env: env,
		Log: i.log,
	})
	if err != nil {
		return fmt.Errorf("instance %s: %w", i.name, err)
	}

	i.proc = proc
	i.state = stateRunning
	i.runs++
	i.logPos = pos

	i.cluster.journal.add(event{Event: "start", Instance: i.name, Run: i.runs, PID: proc.Pid()})
	i.exitRecorded = i.cluster.watch(i.name, i.runs, proc)

	return nil
}

// closeLog closes the log file. The log is still readable after that.
func (i *Instance) closeLog() error {
	i.mu.Lock()
	defer i.mu.Unlock()

	if i.log == nil {
		return nil
	}

	return i.log.Close()
}

func (i *Instance) hasStarted() bool {
	i.mu.Lock()
	defer i.mu.Unlock()

	return i.proc != nil
}

func (i *Instance) currentState() state {
	i.mu.Lock()
	defer i.mu.Unlock()

	return i.state
}

// isServing tells whether the instance is expected to answer.
func (i *Instance) isServing() bool {
	i.mu.Lock()
	defer i.mu.Unlock()

	return i.state == stateRunning && i.crashLocked() == nil
}

// crash returns an error if the instance has exited and the test has not
// asked for it.
func (i *Instance) crash() error {
	i.mu.Lock()
	defer i.mu.Unlock()

	if crash := i.crashLocked(); crash != nil {
		return crash
	}

	return nil
}

// handledCrashes returns the number of crashes handled by the test.
func (i *Instance) handledCrashes() int {
	i.mu.Lock()
	defer i.mu.Unlock()

	return len(i.crashes)
}

// crashAfter returns the last crash that is not one of the first handled ones,
// or nil.
func (i *Instance) crashAfter(handled int) *exitError {
	i.mu.Lock()
	defer i.mu.Unlock()

	if crash := i.crashLocked(); crash != nil {
		return crash
	}
	if len(i.crashes) > handled {
		return i.crashes[len(i.crashes)-1]
	}

	return nil
}

func (i *Instance) crashLocked() *exitError {
	if i.state == stateStopped || !hasExited(i.proc) {
		return nil
	}

	return &exitError{instance: i.name, err: i.proc.Err()}
}

// exitError tells that an instance has exited on its own.
type exitError struct {
	instance string
	// err is *exec.ExitError or nil if the exit status is 0.
	err error
}

// Error returns a message with the exit status.
func (e *exitError) Error() string {
	return fmt.Sprintf("instance %s has exited on its own: %s", e.instance, exitStatus(e.err))
}

// Unwrap returns an error of the process.
func (e *exitError) Unwrap() error {
	return e.err
}

func hasExited(proc *process.Process) bool {
	select {
	case <-proc.Done():
		return true
	default:
		return false
	}
}

// hasSnapshot tells whether the instance has data to start from.
func hasSnapshot(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}

	return slices.ContainsFunc(entries, func(entry os.DirEntry) bool {
		return filepath.Ext(entry.Name()) == ".snap"
	})
}

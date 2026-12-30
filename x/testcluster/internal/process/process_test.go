//go:build unix

package process

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	// scriptSleep exits on SIGTERM because of the default action.
	scriptSleep = `echo ready; exec sleep 60`
	// scriptTrap handles SIGTERM and exits with the code 0.
	scriptTrap = `trap 'echo stopped; exit 0' TERM; echo ready; while :; do sleep 0.01; done`
	// scriptIgnore ignores SIGTERM: exec keeps signals ignored.
	scriptIgnore = `trap '' TERM; echo ready; exec sleep 60`
)

var reReady = regexp.MustCompile(`^ready$`)

func shellOpts(log *Log, script string, args ...string) Opts {
	return Opts{
		Path: "/bin/sh",
		Args: append([]string{"-c", script, "sh"}, args...),
		Env:  []string{"PATH=" + os.Getenv("PATH")},
		Log:  log,
	}
}

func startShell(t *testing.T, log *Log, script string) *Process {
	t.Helper()

	p, err := Start(shellOpts(log, script))
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Kill() })

	return p
}

// startReady starts a script and waits until it has printed "ready".
func startReady(t *testing.T, log *Log, script string) *Process {
	t.Helper()

	from, err := log.Size()
	require.NoError(t, err)

	p := startShell(t, log, script)

	_, _, err = log.Wait(testContext(t), reReady, from, p.Done())
	require.NoError(t, err)

	return p
}

func waitExit(t *testing.T, p *Process) {
	t.Helper()

	select {
	case <-p.Done():
	case <-testContext(t).Done():
		require.Fail(t, "The process has not exited.")
	}
}

func requireSignaled(t *testing.T, p *Process, sig syscall.Signal) {
	t.Helper()

	var exitErr *exec.ExitError
	require.ErrorAs(t, p.Err(), &exitErr)

	status, ok := exitErr.Sys().(syscall.WaitStatus)
	require.True(t, ok)
	require.True(t, status.Signaled())
	require.Equal(t, sig, status.Signal())
}

func TestStart_environment(t *testing.T) {
	t.Setenv("TC_PROCESS_PARENT", "inherited")

	dir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)

	log := openTestLog(t)
	opts := shellOpts(log, `pwd -P; echo "$1 $TC_PROCESS_OWN [$TC_PROCESS_PARENT]"; echo err >&2`,
		"arg")
	opts.Dir = dir
	opts.Env = []string{"TC_PROCESS_OWN=own"}

	p, err := Start(opts)
	require.NoError(t, err)
	waitExit(t, p)
	require.NoError(t, p.Err())
	require.Equal(t, dir+"\narg own []\nerr\n", readLog(t, log))
}

func TestStart_nilEnvIsEmpty(t *testing.T) {
	t.Setenv("TC_PROCESS_PARENT", "inherited")

	log := openTestLog(t)
	opts := shellOpts(log, `echo "[$TC_PROCESS_PARENT]"`)
	opts.Env = nil

	p, err := Start(opts)
	require.NoError(t, err)
	waitExit(t, p)
	require.Equal(t, "[]\n", readLog(t, log))
}

func TestStart_stdinIsNull(t *testing.T) {
	log := openTestLog(t)

	// cat exits at once only if there is nothing to read.
	p := startShell(t, log, `cat; echo eof`)
	waitExit(t, p)
	require.NoError(t, p.Err())
	require.Equal(t, "eof\n", readLog(t, log))
}

func TestStart_relativePath(t *testing.T) {
	dir := t.TempDir()
	// BusyBox chooses the program by this name.
	require.NoError(t, os.Symlink("/bin/sh", filepath.Join(dir, "sh")))
	t.Chdir(dir)

	log := openTestLog(t)
	opts := shellOpts(log, "exit 0")
	opts.Path = "./sh"
	opts.Dir = t.TempDir()

	p, err := Start(opts)
	require.NoError(t, err)
	waitExit(t, p)
	require.NoError(t, p.Err())
}

func TestStart_error(t *testing.T) {
	log := openTestLog(t)

	t.Run("no log", func(t *testing.T) {
		_, err := Start(shellOpts(nil, "exit 0"))
		require.ErrorContains(t, err, "no log")
	})

	t.Run("no executable", func(t *testing.T) {
		opts := shellOpts(log, "exit 0")
		opts.Path = filepath.Join(t.TempDir(), "missing")

		_, err := Start(opts)
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("no directory", func(t *testing.T) {
		opts := shellOpts(log, "exit 0")
		opts.Dir = filepath.Join(t.TempDir(), "missing")

		_, err := Start(opts)
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("closed log", func(t *testing.T) {
		closed := openTestLog(t)
		require.NoError(t, closed.Close())

		_, err := Start(shellOpts(closed, "exit 0"))
		require.ErrorIs(t, err, os.ErrClosed)
	})
}

func TestProcess_Err_exitCode(t *testing.T) {
	p := startShell(t, openTestLog(t), "exit 3")
	waitExit(t, p)

	var exitErr *exec.ExitError
	require.ErrorAs(t, p.Err(), &exitErr)
	require.Equal(t, 3, exitErr.ExitCode())
}

func TestProcess_Err_running(t *testing.T) {
	p := startReady(t, openTestLog(t), scriptSleep)
	require.NoError(t, p.Err())
	require.NoError(t, syscall.Kill(p.Pid(), 0))
}

func TestProcess_Stop(t *testing.T) {
	log := openTestLog(t)
	p := startReady(t, log, scriptTrap)

	require.NoError(t, p.Stop(testContext(t)))
	require.True(t, isClosed(p.Done()))
	require.NoError(t, p.Err())
	require.Equal(t, "ready\nstopped\n", readLog(t, log))
}

func TestProcess_Stop_defaultAction(t *testing.T) {
	p := startReady(t, openTestLog(t), scriptSleep)

	require.NoError(t, p.Stop(testContext(t)))
	requireSignaled(t, p, syscall.SIGTERM)
}

func TestProcess_Stop_deadline(t *testing.T) {
	p := startReady(t, openTestLog(t), scriptIgnore)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	require.ErrorIs(t, p.Stop(ctx), context.DeadlineExceeded)
	require.True(t, isClosed(p.Done()))
	requireSignaled(t, p, syscall.SIGKILL)
}

func TestProcess_Stop_paused(t *testing.T) {
	log := openTestLog(t)
	p := startReady(t, log, scriptTrap)

	require.NoError(t, p.Pause())
	require.NoError(t, p.Stop(testContext(t)))
	require.NoError(t, p.Err())
	require.Equal(t, "ready\nstopped\n", readLog(t, log))
}

func TestProcess_Kill(t *testing.T) {
	p := startReady(t, openTestLog(t), scriptIgnore)

	require.NoError(t, p.Kill())
	require.True(t, isClosed(p.Done()))
	requireSignaled(t, p, syscall.SIGKILL)
}

func TestProcess_Kill_paused(t *testing.T) {
	p := startReady(t, openTestLog(t), scriptSleep)

	require.NoError(t, p.Pause())
	require.NoError(t, p.Kill())
	requireSignaled(t, p, syscall.SIGKILL)
}

func TestProcess_afterExit(t *testing.T) {
	p := startShell(t, openTestLog(t), "exit 0")
	waitExit(t, p)

	require.NoError(t, p.Kill())
	require.NoError(t, p.Stop(testContext(t)))

	// The exit wins over a done context.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	for range 20 {
		require.NoError(t, p.Stop(ctx))
	}

	require.ErrorIs(t, p.Pause(), os.ErrProcessDone)
	require.ErrorIs(t, p.Resume(), os.ErrProcessDone)
	require.NoError(t, p.Err())
}

func TestProcess_Pause_Resume(t *testing.T) {
	log := openTestLog(t)
	p := startReady(t, log, scriptTrap)

	require.NoError(t, p.Pause())

	// A paused process does not handle SIGTERM, a resumed one does.
	require.NoError(t, p.signal(syscall.SIGTERM))

	select {
	case <-p.Done():
		require.Fail(t, "The paused process has exited.")
	case <-time.After(100 * time.Millisecond):
	}

	require.NoError(t, p.Resume())
	waitExit(t, p)
	require.NoError(t, p.Err())
}

func TestProcess_concurrentUse(t *testing.T) {
	for range 20 {
		log := openTestLog(t)
		// It exits by itself about the time it is stopped.
		p := startReady(t, log, `echo ready; sleep 0.005; echo last`)
		ctx := testContext(t)

		var wg sync.WaitGroup

		for _, f := range []func(){
			func() { _ = p.Pause() },
			func() { _ = p.Resume() },
			func() { _ = p.Stop(ctx) },
			func() { _ = p.Stop(ctx) },
			func() { _ = p.Kill() },
			func() { _ = p.Kill() },
			func() { _ = p.Err() },
			func() { _, _, _ = log.Wait(ctx, regexp.MustCompile("never"), 0, p.Done()) },
			func() { _ = log.Mark("mark") },
			func() { _ = log.Tail(10) },
		} {
			wg.Add(1)

			go func() {
				defer wg.Done()
				f()
			}()
		}

		wg.Wait()
		require.NoError(t, ctx.Err())
		require.True(t, isClosed(p.Done()))
	}
}

func TestProcess_twoRuns(t *testing.T) {
	log := openTestLog(t)

	require.NoError(t, log.Mark("run 1"))
	// The first run leaves a partial line.
	waitExit(t, startShell(t, log, "echo ready; printf partial"))

	require.NoError(t, log.Mark("run 2"))

	from, err := log.Size()
	require.NoError(t, err)

	p := startShell(t, log, "echo ready")
	waitExit(t, p)

	require.Equal(t, "run 1\nready\npartial\nrun 2\nready\n", readLog(t, log))

	// Only the second run is searched.
	line, next, err := log.Wait(testContext(t), reReady, from, p.Done())
	require.NoError(t, err)
	require.Equal(t, "ready", line)
	require.Equal(t, from+int64(len("ready\n")), next)
}

func TestLog_Wait_processExits(t *testing.T) {
	for range 20 {
		log := openTestLog(t)
		p := startShell(t, log, "echo ready")

		line, next, err := log.Wait(testContext(t), reReady, 0, p.Done())
		require.NoError(t, err)
		require.Equal(t, "ready", line)

		_, _, err = log.Wait(testContext(t), reReady, next, p.Done())
		require.ErrorContains(t, err, "the process has exited")
	}
}

//go:build linux

package process

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	// envParentLog turns the test binary into a parent of a process that
	// writes to the log.
	envParentLog = "TC_PROCESS_PARENT_LOG"
	// envParentFIFO is a FIFO that the process keeps open.
	envParentFIFO = "TC_PROCESS_PARENT_FIFO"
)

func TestMain(m *testing.M) {
	if path := os.Getenv(envParentLog); path != "" {
		if err := runParent(path, os.Getenv(envParentFIFO)); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}

		os.Exit(0)
	}

	os.Exit(m.Run())
}

// runParent starts a paused process and waits to be killed.
func runParent(path, fifo string) error {
	log, err := OpenLog(path)
	if err != nil {
		return err
	}

	p, err := Start(shellOpts(log, `exec 3>"$1"; echo ready; kill -STOP $$; sleep 60`, fifo))
	if err != nil {
		return err
	}

	select {
	case <-p.Done():
		return p.Err()
	case <-time.After(time.Minute):
		return p.Kill()
	}
}

func TestStart_diesWithParent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fifo")
	require.NoError(t, syscall.Mkfifo(path, 0o600))

	// Without O_NONBLOCK it would wait for a writer.
	fifo, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	require.NoError(t, err)

	defer func() { _ = fifo.Close() }()

	binary, err := os.Executable()
	require.NoError(t, err)

	log := openTestLog(t)
	parent, err := Start(Opts{
		Path: binary,
		Env: append(os.Environ(),
			envParentLog+"="+log.Path(),
			envParentFIFO+"="+path),
		Log: log,
	})
	require.NoError(t, err)

	defer func() { _ = parent.Kill() }()

	_, _, err = log.Wait(testContext(t), reReady, 0, parent.Done())
	require.NoError(t, err, log.Tail(10))

	// The parent has no chance to clean up.
	require.NoError(t, parent.Kill())

	// The end of the file means that the only writer has died.
	require.NoError(t, fifo.SetReadDeadline(time.Now().Add(testTimeout)))

	_, err = io.ReadAll(fifo)
	require.NoError(t, err)
}

func TestStart_outlivesThread(t *testing.T) {
	var (
		log = openTestLog(t)
		p   *Process
		err error
		tid int
	)

	// The main thread never ends, so the goroutine must run on another one. The
	// runtime does not reuse the main thread after the first attempt.
	for tid == 0 || tid == os.Getpid() {
		done := make(chan struct{})

		go func() {
			defer close(done)

			// The thread ends together with the goroutine: it is never unlocked.
			runtime.LockOSThread()

			tid = syscall.Gettid()
			if tid != os.Getpid() {
				p, err = Start(shellOpts(log, scriptTrap))
			}
		}()

		<-done
	}

	require.NoError(t, err)

	defer func() { _ = p.Kill() }()

	require.Eventually(t, func() bool {
		_, err := os.Stat(fmt.Sprintf("/proc/self/task/%d", tid))

		return os.IsNotExist(err)
	}, testTimeout, time.Millisecond)

	_, _, err = log.Wait(testContext(t), reReady, 0, p.Done())
	require.NoError(t, err)

	// The process handles SIGTERM, so it has not been killed.
	require.NoError(t, p.Stop(testContext(t)))
	require.NoError(t, p.Err())
}

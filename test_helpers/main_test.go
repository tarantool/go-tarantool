package test_helpers

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
)

// newInstWithBrokenWorkDir returns an instance whose options point at a work
// directory path that is already occupied by a regular file. StartTarantool
// then fails while preparing that directory, before it forks a process, so
// the failure needs no Tarantool binary and costs no time.
func newInstWithBrokenWorkDir(t *testing.T) *TarantoolInstance {
	t.Helper()

	workDir := filepath.Join(t.TempDir(), "not_a_dir")
	require.NoError(t, os.WriteFile(workDir, []byte("occupied"), 0o600))

	return &TarantoolInstance{
		Cmd: &exec.Cmd{},
		Opts: StartOpts{
			Listen:  "127.0.0.1:0",
			WorkDir: workDir,
		},
	}
}

func TestRestartTarantool_StartFails(t *testing.T) {
	inst := newInstWithBrokenWorkDir(t)

	var err error
	require.NotPanics(t, func() { err = RestartTarantool(inst) }, "restart must not panic")
	require.Error(t, err, "expected the start error to be returned")
	require.NotNil(t, inst.Cmd, "the instance must be left usable on failure")
	require.Nil(t, inst.Cmd.Process, "no process must be adopted from a failed start")
}

func TestRestartTarantool_NoInstance(t *testing.T) {
	require.NotPanics(t, func() {
		require.Error(t, RestartTarantool(nil), "nil instance")
		require.Error(t, RestartTarantool(&TarantoolInstance{}), "instance without a command")
	})
}

// exitingStartOpts returns options for an instance whose "tarantool" binary
// is bin, which exits right after start.
func exitingStartOpts(t *testing.T, bin string) StartOpts {
	t.Helper()

	path, err := exec.LookPath(bin)
	if err != nil {
		t.Skipf("no %q binary: %s", bin, err)
	}
	t.Setenv("TARANTOOL_BIN", path)

	const addr = "127.0.0.1:1"
	return StartOpts{
		Dialer:       tarantool.NetDialer{Address: addr},
		Listen:       addr,
		WorkDir:      t.TempDir(),
		ConnectRetry: 1,
		RetryTimeout: time.Minute,
	}
}

func TestStartTarantool_FailsFastOnExit(t *testing.T) {
	for _, tc := range []struct {
		name string
		bin  string
	}{
		{name: "failure", bin: "false"},
		{name: "success", bin: "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := exitingStartOpts(t, tc.bin)

			start := time.Now()
			inst, err := StartTarantool(opts)
			elapsed := time.Since(start)

			require.Nil(t, inst)
			require.ErrorContains(t, err, "unexpected terminated Tarantool")
			// Waiting before the retry would take RetryTimeout.
			require.Less(t, elapsed, opts.RetryTimeout/2)
		})
	}
}

func TestStopTarantool_NilInstance(t *testing.T) {
	require.NotPanics(t, func() {
		StopTarantool(nil)
		StopTarantoolWithCleanup(nil)
		require.NoError(t, (*TarantoolInstance)(nil).Stop())
	})
}

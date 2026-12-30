package testcluster_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/testcluster"
)

// envChild is a name of a scenario for TestChild.
const envChild = "TESTCLUSTER_CHILD"

// crash makes an instance exit as after a failure: without a graceful shutdown
// and with the status 3.
func crash(ctx context.Context, i *testcluster.Instance) {
	_, _ = i.Eval(ctx, `
        require('log').error('Something is wrong.')
        -- In contrast to os.exit, it does not wait for this request.
        local ffi = require('ffi')
        ffi.cdef('void _exit(int status);')
        ffi.C._exit(3)
    `)
}

// TestChild is run only by TestRun_child in another process: the scenarios
// fail the test or terminate the process.
func TestChild(t *testing.T) {
	scenario := os.Getenv(envChild)
	if scenario == "" {
		t.Skip("It is a part of TestRun_child.")
	}

	c := testcluster.Run(t, oneNode())
	instance := c.Instance("a")

	// An exit that is noticed: the state of the process is known.
	crashAndWait := func() {
		err := c.Wait(testContext(t), func(ctx context.Context, _ *testcluster.Cluster) error {
			crash(ctx, instance)
			return context.Canceled
		})
		require.ErrorContains(t, err, "exit status 3")
	}

	switch scenario {
	case "pass":
	case "skip":
		t.SkipNow()
	case "fail now":
		t.FailNow()
	case "panic":
		panic("The test has panicked.")
	case "runtime error":
		var m map[string]int
		m["x"] = 1
	case "panic in a subtest":
		t.Run("subtest", func(*testing.T) { panic("The test has panicked.") })
	case "recovered panic":
		func() {
			defer func() { _ = recover() }()
			panic("The test has recovered.")
		}()
	case "timeout":
		select {}
	case "crash":
		crashAndWait()
	case "handled crash":
		crashAndWait()
		require.ErrorContains(t, instance.Stop(testContext(t)), "exit status 3")
	case "restarted crash":
		crashAndWait()
		require.NoError(t, instance.Restart(testContext(t)))
	default:
		t.Fatalf("Unknown scenario %q.", scenario)
	}
}

func TestRun_child(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name string
		ok   bool
		kept bool
		// output is a regular expression.
		output string
	}{
		{"pass", true, false, "--- PASS: TestChild"},
		{"skip", true, false, "--- SKIP: TestChild"},
		{"recovered panic", true, false, "--- PASS: TestChild"},
		{"fail now", false, true, "--- FAIL: TestChild"},
		{"panic", false, true, "panic: The test has panicked."},
		{"runtime error", false, true, "panic: assignment to entry in nil map"},
		{"panic in a subtest", false, true, "panic: The test has panicked."},
		{"timeout", false, true, "panic: test timed out"},
		{"crash", false, true,
			`(?s)instance a has exited on its own: exit status 3.*Something is wrong\.` +
				`.*--- FAIL: TestChild`},
		{"handled crash", true, false, "--- PASS: TestChild"},
		{"restarted crash", true, false, "--- PASS: TestChild"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			// The rest of the scenarios do not reach it.
			timeout := waitTimeout
			if test.name == "timeout" {
				timeout = 3 * time.Second
			}

			// A terminated process leaves its sockets there. The path from
			// t.TempDir is too long for them.
			root, err := os.MkdirTemp("", "c") //nolint:usetesting
			require.NoError(t, err)
			t.Cleanup(func() { _ = os.RemoveAll(root) })

			cmd := exec.CommandContext(testContext(t), os.Args[0],
				"-test.run=^TestChild$", "-test.v", "-test.timeout="+timeout.String())
			cmd.Env = append(os.Environ(), envChild+"="+test.name,
				"TNT_TEST_ARTIFACTS="+root, "TMPDIR="+root)
			out, err := cmd.CombinedOutput()

			require.Equal(t, test.ok, err == nil, "%s\n%s", err, out)
			require.Regexp(t, test.output, string(out))

			// The path is known even if the process has been terminated.
			match := regexp.MustCompile(`the files of the cluster are in (\S+)`).
				FindSubmatch(out)
			require.NotNil(t, match, string(out))
			dir := string(match[1])
			require.Contains(t, dir, root)

			if !test.kept {
				require.NoDirExists(t, dir, string(out))
				require.NotContains(t, string(out), "are kept in")
				return
			}
			require.FileExists(t, filepath.Join(dir, "a", "tarantool.log"), string(out))
			if test.name != "timeout" {
				require.Contains(t, string(out), "the files of the cluster are kept in "+dir)
			}
		})
	}
}

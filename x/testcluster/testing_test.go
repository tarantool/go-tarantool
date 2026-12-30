package testcluster_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/testcluster"
)

// oneNode is a specification of the smallest cluster.
func oneNode() testcluster.Spec {
	return anyVersion(testcluster.Spec{
		Replicasets: []testcluster.Replicaset{replicaset("r", "a")},
	})
}

// requireNoFiles checks that a cluster has left nothing.
func requireNoFiles(t *testing.T, i *testcluster.Instance) {
	t.Helper()

	require.NoDirExists(t, i.Paths().Dir)
	require.NoDirExists(t, filepath.Dir(i.Paths().Dir))
	require.NoDirExists(t, filepath.Dir(i.Paths().Socket))
}

func TestRun_passed(t *testing.T) {
	t.Parallel()

	var instance *testcluster.Instance

	tb := &fakeTB{name: t.Name() + "/passed"}
	tb.run(func(tb testcluster.TB) {
		c := testcluster.Run(tb, oneNode())
		instance = c.Instance("a")
	})

	require.NotNil(t, instance, tb.failure)
	require.Empty(t, tb.failure)
	require.Empty(t, tb.errors)
	require.Equal(t, []string{
		"testcluster: the files of the cluster are in " + filepath.Dir(instance.Paths().Dir),
	}, tb.logs)
	requireNoFiles(t, instance)
}

func TestRun_failed(t *testing.T) {
	t.Parallel()

	var c *testcluster.Cluster

	tb := &fakeTB{name: t.Name() + "/failed"}
	tb.run(func(tb testcluster.TB) {
		c = testcluster.Run(tb, oneNode())
		tb.Fatalf("The test has failed.")
	})

	require.NotNil(t, c)
	defer removeFiles(t, c.Dir())

	require.Equal(t, "The test has failed.", tb.failure)
	require.Contains(t, c.Dir(), filepath.Join("x", "testcluster", tb.name))
	require.Empty(t, tb.errors)
	require.Equal(t, []string{
		"testcluster: the files of the cluster are in " + c.Dir(),
		"testcluster: the files of the cluster are kept in " + c.Dir(),
	}, tb.logs)

	paths := c.Instance("a").Paths()
	require.FileExists(t, paths.Log)
	snaps, err := filepath.Glob(filepath.Join(paths.Snap, "*.snap"))
	require.NoError(t, err)
	require.NotEmpty(t, snaps)
	require.NoDirExists(t, filepath.Dir(paths.Socket))
}

// TestRun_closed checks a test that closes the cluster itself.
func TestRun_closed(t *testing.T) {
	t.Parallel()

	for _, keep := range []bool{false, true} {
		t.Run(fmt.Sprintf("keep %t", keep), func(t *testing.T) {
			t.Parallel()

			var c *testcluster.Cluster

			tb := &fakeTB{name: t.Name()}
			tb.run(func(tb testcluster.TB) {
				c = testcluster.Run(tb, oneNode())
				if err := c.Close(testcluster.KeepIf(keep)); err != nil {
					tb.Fatalf("Unexpected error: %s.", err)
				}
				tb.Fatalf("The test has failed.")
			})

			require.Equal(t, "The test has failed.", tb.failure)
			if !keep {
				require.Len(t, tb.logs, 1, "The files are deleted already.")
				requireNoFiles(t, c.Instance("a"))
				return
			}
			require.Len(t, tb.logs, 2)
			require.Contains(t, tb.logs[1], "are kept in "+c.Dir())
			require.DirExists(t, c.Dir())
			removeFiles(t, c.Dir())
		})
	}
}

// TestRun_hangingStop checks an instance that does not react to SIGTERM.
func TestRun_hangingStop(t *testing.T) {
	t.Parallel()

	var c *testcluster.Cluster

	tb := &fakeTB{name: t.Name()}
	tb.run(func(tb testcluster.TB) {
		c = testcluster.Run(tb, oneNode())
		testcluster.SetStopTimeout(c, 100*time.Millisecond)

		_, err := c.Instance("a").Eval(testContext(t), `
            box.ctl.set_on_shutdown_timeout(1000)
            box.ctl.on_shutdown(function() require('fiber').sleep(1000) end)
        `)
		if err != nil {
			tb.Fatalf("Unexpected error: %s.", err)
		}
	})

	require.Empty(t, tb.failure)
	require.Len(t, tb.errors, 1)
	require.Contains(t, tb.errors[0], "has not exited after SIGTERM and is killed")
	require.FileExists(t, c.Instance("a").Paths().Log)
	removeFiles(t, c.Dir())
}

// TestRun_initScript checks that an error of the init script is in the message
// of the failed test: the log may be unavailable after a run on CI.
func TestRun_initScript(t *testing.T) {
	t.Parallel()

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()

		for _, test := range []struct {
			name, script string
			want         []string
		}{
			{"error", "local function f() error('Lua is broken.') end\n\nf()",
				[]string{"init.lua:1: Lua is broken.", "stack traceback", "init.lua:3:"}},
			{"syntax", "local 1", []string{"init.lua:1:", "expected near '1'"}},
			// The message has more lines than LogTail.
			{"module", "require('no.such.module')",
				[]string{"init.lua:1:", "module 'no.such.module' not found"}},
		} {
			t.Run(test.name, func(t *testing.T) {
				t.Parallel()

				spec := oneNode()
				spec.Replicasets = []testcluster.Replicaset{replicaset("r", "a", "b")}
				spec.App = writeApp(t, map[string]string{"init.lua": test.script})
				spec.Init = "init.lua"
				spec.Backend = backend

				tb := &fakeTB{name: t.Name()}
				start := time.Now()
				tb.run(func(tb testcluster.TB) {
					testcluster.Run(tb, spec)
				})

				// StartTimeout is not reached.
				require.Less(t, time.Since(start), waitTimeout)
				require.Contains(t, tb.failure, "has exited on its own: exit status 1")
				for _, want := range test.want {
					require.Contains(t, tb.failure, want)
				}

				require.Equal(t, 1, strings.Count(tb.failure, "The end of the log of a "))
				require.Equal(t, 1, strings.Count(tb.failure, "The end of the log of b "))

				require.Empty(t, tb.errors)
				require.Len(t, tb.logs, 2)
				_, dir, ok := strings.Cut(tb.logs[1], "the files of the cluster are kept in ")
				require.True(t, ok, tb.logs[1])
				require.FileExists(t, filepath.Join(dir, "a", "tarantool.log"))
				removeFiles(t, dir)
			})
		}
	})
}

// TestRun_secondaryCrash checks that the failure of the instance that exits
// first does not hide the one that has caused it.
func TestRun_secondaryCrash(t *testing.T) {
	t.Parallel()

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()

		spec := oneNode()
		spec.Replicasets = []testcluster.Replicaset{replicaset("r", "a", "b")}
		spec.Backend = backend
		spec.Init = "init.lua"
		spec.App = writeApp(t, map[string]string{"init.lua": `
            if box.info.ro then
                error('It is the consequence.')
            end

            -- Wait for the exit of the other instance.
            local listen = box.cfg.listen
            if type(listen) == 'table' then
                listen = listen[1].uri or listen[1]
            end
            local socket = listen:match('unix/:(.*)'):gsub('a%.sock$', 'b.sock')
            while true do
                local peer = require('socket').tcp_connect('unix/', socket)
                if peer == nil then
                    -- The harness must notice the other exit first.
                    require('fiber').sleep(0.1)
                    error('It is the cause.')
                end
                peer:close()
                require('fiber').sleep(0.001)
            end
        `})

		tb := &fakeTB{name: t.Name()}
		tb.run(func(tb testcluster.TB) {
			testcluster.Run(tb, spec)
		})

		require.Contains(t, tb.failure, "instance b has exited on its own: exit status 1")
		require.Contains(t, tb.failure, "It is the consequence.")
		require.Contains(t, tb.failure, "It is the cause.")

		require.Len(t, tb.logs, 2)
		_, dir, _ := strings.Cut(tb.logs[1], "are kept in ")
		removeFiles(t, dir)
	})
}

func TestRun_skipped(t *testing.T) {
	t.Parallel()

	spec := oneNode()
	spec.Require = []testcluster.Requirement{
		testcluster.MinVersion(2, 11), testcluster.MinVersion(1000, 0),
	}

	tb := &fakeTB{name: t.Name()}
	tb.run(func(tb testcluster.TB) {
		testcluster.Run(tb, spec)
		tb.Fatalf("The test must be stopped.")
	})

	require.Empty(t, tb.failure)
	require.Contains(t, tb.skip, "Tarantool 1000.0 or newer is needed")
	require.Empty(t, tb.cleanups)
}

func TestRun_invalidSpec(t *testing.T) {
	t.Parallel()

	tb := &fakeTB{name: t.Name()}
	tb.run(func(tb testcluster.TB) {
		testcluster.Run(tb, testcluster.Spec{})
	})

	require.Equal(t, "testcluster: failed to create a cluster: "+
		"the specification has no instances", tb.failure)
	require.Empty(t, tb.cleanups)
}

func TestStart_app(t *testing.T) {
	t.Parallel()

	errPrepare := errors.New("the build has failed")

	for _, test := range []struct {
		name string
		app  testcluster.App
		err  error
	}{
		{"failed", testcluster.AppFunc(
			func(_ context.Context, env testcluster.Env) (string, error) {
				if !filepath.IsAbs(env.Tarantool) {
					return "", errors.New("the path is not absolute")
				}
				return "", errPrepare
			}), errPrepare},
		{"no directory", testcluster.Dir("testdata/none"), fs.ErrNotExist},
		{"no script", testcluster.Dir("testdata"), fs.ErrNotExist},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			spec := oneNode()
			spec.Name = t.Name()
			spec.App = test.app
			spec.Init = "init.lua"

			c, err := testcluster.New(spec)
			require.NoError(t, err)
			require.ErrorIs(t, c.Start(context.Background()), test.err)
			require.DirExists(t, c.Dir())
			require.NoError(t, c.Close(testcluster.KeepIf(false)))
			requireNoFiles(t, c.Instance("a"))
		})
	}
}

package testcluster_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/testcluster"
)

// requireRuns checks how many times an instance has run the init script.
func requireRuns(ctx context.Context, t *testing.T, i *testcluster.Instance, runs int) {
	t.Helper()

	res, err := i.Eval(ctx, `return init_runs`)
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.EqualValues(t, runs, res[0], "instance %s", i.Name())
}

func TestUpdate_leader(t *testing.T) {
	t.Parallel()

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()

		c := testcluster.Run(t, testcluster.Spec{
			App: writeApp(t, map[string]string{"init.lua": `
                rawset(_G, 'init_runs', (rawget(_G, 'init_runs') or 0) + 1)
                if not box.info.ro then
                    box.schema.space.create('kv', {if_not_exists = true})
                    box.space.kv:create_index('primary', {if_not_exists = true})
                end
            `}),
			Init: "init.lua",
			Replicasets: []testcluster.Replicaset{
				replicaset("r1", "a", "b", "c"), replicaset("r2", "d"),
			},
			Backend: backend,
			Config:  map[string]any{"replication": map[string]any{"timeout": 0.25}},
			BoxCfg:  map[string]any{"replication_timeout": 0.25},
		})
		ctx := testContext(t)
		a, b := c.Instance("a"), c.Instance("b")

		// A lost change would be a duplicate key, which stops the replication.
		stop := make(chan struct{})
		written := make(chan int)
		go func() {
			total := 0
			defer func() { written <- total }()
			for {
				select {
				case <-stop:
					return
				default:
				}
				for _, i := range []*testcluster.Instance{a, b} {
					_, err := i.Eval(ctx, `box.space.kv:auto_increment({'x'})`)
					if err == nil {
						total++
					}
				}
			}
		}()

		require.NoError(t, c.Update(ctx, testcluster.SetLeader("r1", "b")))
		require.NoError(t, c.Wait(ctx, testcluster.LeaderIs("r1", "b"),
			testcluster.LeaderIs("r2", "d")))
		require.NoError(t, c.Update(ctx, testcluster.SetLeader("r1", "a")))
		require.NoError(t, c.Update(ctx, testcluster.SetLeader("r1", "b")))

		close(stop)
		total := <-written
		require.NoError(t, c.Wait(ctx, testcluster.Synced("r1")))
		for _, name := range []string{"a", "b", "c"} {
			res, err := c.Instance(name).Eval(ctx, `return box.space.kv:count()`)
			require.NoError(t, err)
			require.EqualValues(t, total, res[0], "instance %s", name)
			requireRuns(ctx, t, c.Instance(name), 1)
		}

		// A restart does not return the old leader.
		require.NoError(t, a.Restart(ctx))
		require.NoError(t, b.Restart(ctx))
		require.NoError(t, c.Wait(ctx, testcluster.LeaderIs("r1", "b")))

		// The former leader is dead or paused.
		require.NoError(t, b.Kill())
		require.NoError(t, c.Update(ctx, testcluster.SetLeader("r1", "a")))
		require.NoError(t, b.Restart(ctx))
		require.NoError(t, c.Wait(ctx))
		require.NoError(t, c.Wait(ctx, testcluster.LeaderIs("r1", "a")))

		require.NoError(t, a.Pause())
		require.NoError(t, c.Update(ctx, testcluster.SetLeader("r1", "b")))
		require.NoError(t, a.Resume())
		res, err := a.Eval(ctx, `return box.info.ro`)
		require.NoError(t, err)
		require.Equal(t, []any{false}, res)
		require.NoError(t, c.Update(ctx))
		require.NoError(t, c.Wait(ctx, testcluster.LeaderIs("r1", "b")))

		// An unknown name does not change anything.
		for _, test := range []struct{ replicaset, instance, reason string }{
			{"r3", "a", `unknown replicaset "r3"`},
			{"r1", "x", `unknown instance "x"`},
			{"r1", "d", "instance d is not in replicaset r1"},
		} {
			err := c.Update(ctx, testcluster.SetLeader(test.replicaset, test.instance))
			require.ErrorContains(t, err, test.reason)
			require.NotContains(t, err.Error(), "The end of the log")
		}
		require.NoError(t, a.Stop(ctx))
		require.ErrorContains(t, c.Update(ctx, testcluster.SetLeader("r1", "a")),
			"instance a can't become the leader: it is not running")
		require.NoError(t, a.Restart(ctx))
		require.NoError(t, c.Wait(ctx))
		require.NoError(t, c.Wait(ctx, testcluster.LeaderIs("r1", "b")))

		if backend == testcluster.BackendScript {
			err = c.Update(ctx, testcluster.SetConfig(map[string]any{}))
			require.ErrorIs(t, err, testcluster.ErrUnsupported)
		}
		require.ErrorContains(t, c.Update(ctx, testcluster.Mutation{}), "mutation 0 is empty")
	})
}

func TestUpdate_config(t *testing.T) {
	t.Parallel()

	c := testcluster.Run(t, testcluster.Spec{
		Replicasets: []testcluster.Replicaset{replicaset("r", "a", "b")},
		Config: map[string]any{
			"replication": map[string]any{"timeout": 0.25},
			"memtx":       map[string]any{"memory": 1 << 26},
		},
		Require: []testcluster.Requirement{testcluster.MinVersion(3, 0)},
	})
	ctx := testContext(t)

	requireOptions := func(memory, readahead int) {
		t.Helper()
		for _, i := range c.Instances() {
			res, err := i.Eval(ctx, `return box.cfg.memtx_memory, box.cfg.readahead,
                box.cfg.replication_timeout`)
			require.NoError(t, err)
			require.EqualValues(t, memory, res[0])
			require.EqualValues(t, readahead, res[1])
			require.InDelta(t, 0.25, res[2], 1e-9)
		}
	}

	require.NoError(t, c.Update(ctx,
		testcluster.SetConfig(map[string]any{"memtx": map[string]any{"memory": 1 << 27}}),
		testcluster.SetConfig(map[string]any{"iproto": map[string]any{"readahead": 20000}}),
		testcluster.SetLeader("r", "b")))
	requireOptions(1<<27, 20000)
	require.NoError(t, c.Wait(ctx, testcluster.LeaderIs("r", "b")))

	// Every version is kept.
	require.FileExists(t, filepath.Join(c.Dir(), "config.1.yaml"))
	require.NoFileExists(t, filepath.Join(c.Dir(), "config.2.yaml"))
	good, err := os.ReadFile(filepath.Join(c.Dir(), "config.yaml"))
	require.NoError(t, err)

	// Tarantool refuses it, and nothing changes. The time is not wasted.
	start := time.Now()
	err = c.Update(ctx, testcluster.SetLeader("r", "a"), testcluster.SetConfig(map[string]any{
		"iproto":  map[string]any{"readahead": 30000},
		"unknown": 1,
	}))
	require.ErrorContains(t, err, "Tarantool has refused the configuration")
	require.ErrorContains(t, err, `Unexpected field "unknown"`)
	require.NotContains(t, err.Error(), "failed to restore")
	require.Less(t, time.Since(start), 20*time.Second)
	requireOptions(1<<27, 20000)
	require.NoError(t, c.Wait(ctx, testcluster.LeaderIs("r", "b")))
	current, err := os.ReadFile(filepath.Join(c.Dir(), "config.yaml"))
	require.NoError(t, err)
	require.Equal(t, string(good), string(current))

	// The package refuses it, Tarantool is not asked.
	require.ErrorContains(t, c.Update(ctx, testcluster.SetConfig(map[string]any{
		"iproto": map[string]any{"listen": []any{}},
	})), "iproto.listen is managed by the test cluster")

	// It takes effect after a restart.
	require.NoError(t, c.Update(ctx, testcluster.SetConfig(map[string]any{
		"iproto": map[string]any{"threads": 2},
	})))
	threads := func(i *testcluster.Instance) any {
		res, err := i.Eval(ctx, `return box.cfg.iproto_threads`)
		require.NoError(t, err)
		return res[0]
	}
	require.EqualValues(t, 1, threads(c.Instance("a")))
	require.NoError(t, c.Instance("a").Restart(ctx))
	require.EqualValues(t, 2, threads(c.Instance("a")))
}

func TestUpdate_election(t *testing.T) {
	t.Parallel()

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()

		c := testcluster.Run(t, testcluster.Spec{
			Replicasets: []testcluster.Replicaset{replicaset("r", "a", "b", "c")},
			Backend:     backend,
			Config: map[string]any{
				"replication": map[string]any{"failover": "election", "timeout": 0.25},
			},
			BoxCfg: map[string]any{"election_mode": "candidate", "replication_timeout": 0.25},
		})
		ctx := testContext(t)

		require.ErrorContains(t, c.Update(ctx, testcluster.SetLeader("r", "b")), "leader")
		require.NoError(t, c.Update(ctx))
	})
}

func TestUpdate_notRunning(t *testing.T) {
	t.Parallel()

	spec := oneNode()
	spec.Name = t.Name()
	c, err := testcluster.New(spec)
	require.NoError(t, err)

	ctx := testContext(t)
	require.ErrorContains(t, c.Update(ctx), "the cluster is not running")
	require.NoError(t, c.Start(ctx))
	require.NoError(t, c.Update(ctx))
	require.NoError(t, c.Close())
	require.ErrorContains(t, c.Update(ctx), "the cluster is not running")
}

// TestUpdate_crash checks that an exit during an update is noticed at once.
func TestUpdate_crash(t *testing.T) {
	t.Parallel()

	spec := oneNode()
	spec.Name = t.Name()
	c, err := testcluster.New(spec)
	require.NoError(t, err)
	defer func() { _ = c.Close(testcluster.KeepIf(false)) }()

	ctx := testContext(t)
	require.NoError(t, c.Start(ctx))
	_, err = c.Instance("a").Eval(ctx, `
        local function exit()
            require('ffi').cdef('void _exit(int status);')
            require('ffi').C._exit(3)
        end
        box.cfg = exit
        if rawget(_G, 'package').loaded.config ~= nil then
            require('config').reload = exit
        end
    `)
	require.NoError(t, err)
	require.ErrorContains(t, c.Update(ctx), "exit status 3")
}

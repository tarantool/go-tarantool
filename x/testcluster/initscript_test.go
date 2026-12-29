package testcluster_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/testcluster"
)

func TestInitScript(t *testing.T) {
	t.Parallel()

	r1 := replicaset("r1", "a", "b")
	r1.Leader = "b"
	c := testcluster.Run(t, testcluster.Spec{
		App:         testcluster.Dir("testdata/custom"),
		InitScript:  "init.lua",
		Replicasets: []testcluster.Replicaset{r1, replicaset("r2", "c")},
		Ready:       []testcluster.Condition{testcluster.LeaderIs("r1", "b")},
	})
	ctx := testContext(t)

	require.Equal(t, testcluster.BackendScript, testcluster.BackendOf(c))

	for _, i := range c.Instances() {
		conn, err := tarantool.Connect(ctx, i.Dialer(), tarantool.Opts{})
		require.NoError(t, err)
		name, err := c.Identify(ctx, conn)
		require.NoError(t, err)
		require.Equal(t, i.Name(), name)
		require.NoError(t, conn.Close())

		snaps, err := filepath.Glob(filepath.Join(i.Paths().Snap, "*.snap"))
		require.NoError(t, err)
		require.NotEmpty(t, snaps)
	}

	res, err := c.Instance("a").Eval(ctx, `
        local r1 = cluster.replicasets.r1
        return cluster.name, cluster.replicaset, cluster.leader, r1.instances.b.leader,
            cluster.uuid == box.info.uuid, r1.uuid == cluster.replicaset_uuid,
            r1.instances.b.uuid, cluster.replicasets.r2.instances.c.listen
    `)
	require.NoError(t, err)
	b, err := c.Instance("b").Eval(ctx, `return box.info.uuid`)
	require.NoError(t, err)
	require.Equal(t, []any{"a", "r1", false, true, true, true, b[0],
		"unix/:" + c.Instance("c").Paths().Socket}, res)

	res, err = c.Instance("a").Eval(ctx, `
        return (box.info.replicaset or box.info.cluster).uuid == cluster.replicaset_uuid
    `)
	require.NoError(t, err)
	require.Equal(t, []any{true}, res)

	// The data survive a restart, and the replication works after it.
	require.NoError(t, c.Instance("b").Restart(ctx))
	_, err = c.Instance("b").Eval(ctx, `box.space.kv:insert({1})`)
	require.NoError(t, err)
	require.NoError(t, c.Wait(ctx, testcluster.Synced("r1")))
	res, err = c.Instance("a").Eval(ctx, `return box.space.kv:count()`)
	require.NoError(t, err)
	require.EqualValues(t, 1, res[0])

	err = c.Update(ctx, testcluster.SetLeader("r1", "a"))
	require.ErrorIs(t, err, testcluster.ErrUnsupported)
	err = c.Update(ctx)
	require.ErrorIs(t, err, testcluster.ErrUnsupported)
}

// TestInitScript_socketPath is not parallel, since it changes the environment.
func TestInitScript_socketPath(t *testing.T) {
	dir, err := os.MkdirTemp("", "k=v") //nolint:usetesting // The path must be short.
	require.NoError(t, err)
	defer func() { require.NoError(t, os.RemoveAll(dir)) }()
	t.Setenv("TMPDIR", dir)

	_, err = testcluster.New(testcluster.Spec{
		Name:        t.Name(),
		App:         testcluster.Dir("testdata/custom"),
		InitScript:  "init.lua",
		Replicasets: []testcluster.Replicaset{replicaset("r", "a")},
	})
	require.ErrorContains(t, err, "use another temporary directory (TMPDIR)")
}

func TestInitScript_testHelpers(t *testing.T) {
	t.Parallel()

	c := testcluster.Run(t, testcluster.Spec{
		App:         testcluster.Dir("testdata/custom"),
		InitScript:  "test_helpers.lua",
		Replicasets: []testcluster.Replicaset{replicaset("r", "a")},
	})

	conn, err := tarantool.Connect(testContext(t), tarantool.NetDialer{
		Address:  c.Instance("a").Address(),
		User:     "test",
		Password: "test",
	}, tarantool.Opts{})
	require.NoError(t, err)
	require.NoError(t, conn.Close())
}

func TestInitScript_mistakes(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name, script, reason string
	}{
		{"no box.cfg", `print('hi')`, "the script has not called box.cfg"},
		{"another UUID", `box.cfg({instance_uuid = '8a274925-a26d-47fc-9e1b-af88ce939412'})`,
			"has the UUID 8a274925-a26d-47fc-9e1b-af88ce939412, but it must be"},
		{"another address", `box.cfg({listen = 'unix/:./other.sock'})`,
			"the instance does not listen on"},
		{"error", `error('Something is wrong.')`, "Something is wrong."},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			c, err := testcluster.New(testcluster.Spec{
				Name:        t.Name(),
				App:         writeApp(t, map[string]string{"init.lua": test.script}),
				InitScript:  "init.lua",
				Replicasets: []testcluster.Replicaset{replicaset("r", "a")},
			})
			require.NoError(t, err)
			defer func() { require.NoError(t, c.Close(testcluster.KeepIf(false))) }()

			err = c.Start(testContext(t))
			require.ErrorContains(t, err, "exited on its own")
			require.ErrorContains(t, err, test.reason)
		})
	}
}

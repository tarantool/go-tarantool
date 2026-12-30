package testcluster_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/testcluster"
)

// slowDown delays each change of the configuration on an instance.
func slowDown(ctx context.Context, t *testing.T, i *testcluster.Instance, delay time.Duration) {
	t.Helper()

	//nolint:dupword // It is Lua.
	_, err := i.Eval(ctx, `
        local delay = ...
        local fiber = require('fiber')
        local cfg = box.cfg
        box.cfg = setmetatable({}, {
            __index = cfg,
            __call = function(_, options)
                fiber.sleep(delay)
                return cfg(options)
            end,
        })
        local ok, config = pcall(require, 'config')
        if ok then
            local reload = config.reload
            config.reload = function(self)
                fiber.sleep(delay)
                return reload(self)
            end
        end
    `, delay.Seconds())
	require.NoError(t, err)
}

func isReadOnly(ctx context.Context, t *testing.T, i *testcluster.Instance) bool {
	t.Helper()

	res, err := i.Eval(ctx, `return box.info.ro`)
	require.NoError(t, err)
	require.Len(t, res, 1)

	return res[0].(bool)
}

// start runs an update in another goroutine and returns a function that waits
// for the result.
func start(update func() error) func() error {
	done := make(chan error, 1)
	go func() { done <- update() }()

	return func() error { return <-done }
}

func fastReplicaset(backend testcluster.Backend, instances ...string) testcluster.Spec {
	return testcluster.Spec{
		Replicasets: []testcluster.Replicaset{replicaset("r1", instances...)},
		Backend:     backend,
		Config:      map[string]any{"replication": map[string]any{"timeout": 0.25}},
		BoxCfg:      map[string]any{"replication_timeout": 0.25},
	}
}

// TestUpdate_order checks that the new leader is not writable until the old one
// is read-only.
func TestUpdate_order(t *testing.T) {
	t.Parallel()

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()

		c := testcluster.Run(t, fastReplicaset(backend, "a", "b"))
		ctx := testContext(t)
		a, b := c.Instance("a"), c.Instance("b")
		slowDown(ctx, t, a, 700*time.Millisecond)

		wait := start(func() error { return c.Update(ctx, testcluster.SetLeader("r1", "b")) })
		checks := 0
		for isReadOnly(ctx, t, b) {
			checks++
		}
		require.True(t, isReadOnly(ctx, t, a), "Both instances are writable.")
		require.NotZero(t, checks)
		require.NoError(t, wait())
	})
}

// TestUpdate_lag checks that the new leader waits for the changes of the old
// one.
func TestUpdate_lag(t *testing.T) {
	t.Parallel()

	c := testcluster.Run(t, fastReplicaset(testcluster.BackendScript, "a", "b"))
	ctx := testContext(t)
	a, b := c.Instance("a"), c.Instance("b")

	_, err := b.Eval(ctx, `uris = box.cfg.replication; box.cfg({replication = {}})`)
	require.NoError(t, err)
	_, err = a.Eval(ctx, `box.schema.space.create('kv'):create_index('pk')`)
	require.NoError(t, err)

	short, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	err = c.Update(short, testcluster.SetLeader("r1", "b"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "the new leader has not got all the changes")
	require.True(t, isReadOnly(ctx, t, b))

	// The new configuration stays, so an update without changes finishes the
	// job.
	_, err = b.Eval(ctx, `box.cfg({replication = uris})`)
	require.NoError(t, err)
	require.NoError(t, c.Update(ctx))
	require.False(t, isReadOnly(ctx, t, b))
	_, err = b.Eval(ctx, `box.space.kv:insert({1})`)
	require.NoError(t, err)
}

// TestUpdate_commitInFlight checks a transaction that is being written to the
// WAL during the switch.
func TestUpdate_commitInFlight(t *testing.T) {
	t.Parallel()

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()

		spec := fastReplicaset(backend, "a", "b")
		spec.Config["wal"] = map[string]any{"mode": "fsync"}
		spec.BoxCfg["wal_mode"] = "fsync"
		c := testcluster.Run(t, spec)
		ctx := testContext(t)

		_, err := c.Instance("a").Eval(ctx, `
            box.schema.space.create('kv'):create_index('pk')
            local pad = string.rep('x', 900 * 1024)
            require('fiber').create(function()
                box.begin()
                for id = 1, 60 do
                    box.space.kv:insert({id, pad})
                end
                box.commit()
            end)
        `)
		require.NoError(t, err)
		require.NoError(t, c.Update(ctx, testcluster.SetLeader("r1", "b")))

		// Without the wait it would be a conflict that stops the replication.
		res, err := c.Instance("b").Eval(ctx, `return box.space.kv:count()`)
		require.NoError(t, err)
		require.EqualValues(t, 60, res[0])
	})
}

// TestUpdate_interference checks an update while the test does something with
// the other instances.
func TestUpdate_interference(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		act     func(ctx context.Context, c *testcluster.Instance) error
		recover func(ctx context.Context, c *testcluster.Instance) error
	}{
		{"kill", func(_ context.Context, i *testcluster.Instance) error { return i.Kill() },
			func(ctx context.Context, i *testcluster.Instance) error { return i.Restart(ctx) }},
		{"pause", func(_ context.Context, i *testcluster.Instance) error { return i.Pause() },
			func(_ context.Context, i *testcluster.Instance) error { return i.Resume() }},
		{"restart",
			func(ctx context.Context, i *testcluster.Instance) error { return i.Restart(ctx) },
			func(context.Context, *testcluster.Instance) error { return nil }},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
				t.Helper()

				c := testcluster.Run(t, fastReplicaset(backend, "a", "b", "c"))
				ctx := testContext(t)
				slowDown(ctx, t, c.Instance("c"), time.Second)

				begin := time.Now()
				wait := start(func() error {
					return c.Update(ctx, testcluster.SetLeader("r1", "b"))
				})
				time.Sleep(300 * time.Millisecond)
				require.NoError(t, test.act(ctx, c.Instance("c")))
				require.NoError(t, wait())
				require.Less(t, time.Since(begin), 15*time.Second)
				require.False(t, isReadOnly(ctx, t, c.Instance("b")))

				require.NoError(t, test.recover(ctx, c.Instance("c")))
				require.NoError(t, c.Update(ctx))
				require.NoError(t, c.Wait(ctx, testcluster.LeaderIs("r1", "b")))
			})
		})
	}
}

// TestUpdate_resumed checks a former leader that is resumed during an update.
func TestUpdate_resumed(t *testing.T) {
	t.Parallel()

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()

		c := testcluster.Run(t, fastReplicaset(backend, "a", "b"))
		ctx := testContext(t)
		slowDown(ctx, t, c.Instance("b"), time.Second)

		require.NoError(t, c.Instance("a").Pause())
		wait := start(func() error { return c.Update(ctx, testcluster.SetLeader("r1", "b")) })
		time.Sleep(300 * time.Millisecond)
		require.NoError(t, c.Instance("a").Resume())
		require.NoError(t, wait())
		require.True(t, isReadOnly(ctx, t, c.Instance("a")))
		require.False(t, isReadOnly(ctx, t, c.Instance("b")))
	})
}

func TestUpdate_allStopped(t *testing.T) {
	t.Parallel()

	spec := oneNode()
	spec.Require = []testcluster.Requirement{testcluster.MinVersion(3, 0)}
	c := testcluster.Run(t, spec)
	ctx := testContext(t)

	require.NoError(t, c.Instance("a").Kill())
	begin := time.Now()
	require.NoError(t, c.Update(ctx, testcluster.SetConfig(map[string]any{
		"iproto": map[string]any{"readahead": 20000},
	})))
	require.Less(t, time.Since(begin), 5*time.Second)
	require.NoError(t, c.Instance("a").Restart(ctx))
	res, err := c.Instance("a").Eval(ctx, `return box.cfg.readahead`)
	require.NoError(t, err)
	require.EqualValues(t, 20000, res[0])
}

// TestUpdate_synchro checks a queue of synchronous transactions that belongs to
// the old leader.
func TestUpdate_synchro(t *testing.T) {
	t.Parallel()

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()

		c := testcluster.Run(t, fastReplicaset(backend, "a", "b"))
		ctx := testContext(t)
		_, err := c.Instance("a").Eval(ctx, `
            box.ctl.promote()
            box.schema.space.create('kv', {is_sync = true}):create_index('pk')
            box.space.kv:insert({1})
        `)
		require.NoError(t, err)

		begin := time.Now()
		err = c.Update(ctx, testcluster.SetLeader("r1", "b"))
		require.ErrorContains(t, err, "call box.ctl.demote() there first")
		require.NotContains(t, err.Error(), "failed to restore")
		require.Less(t, time.Since(begin), 15*time.Second)
		require.False(t, isReadOnly(ctx, t, c.Instance("a")))

		_, err = c.Instance("a").Eval(ctx, `box.ctl.demote()`)
		require.NoError(t, err)
		require.NoError(t, c.Update(ctx, testcluster.SetLeader("r1", "b")))
		require.False(t, isReadOnly(ctx, t, c.Instance("b")))
	})
}

// TestUpdate_context checks that a call does not wait for another one longer
// than it is allowed to, and does not change anything.
func TestUpdate_context(t *testing.T) {
	t.Parallel()

	c := testcluster.Run(t, anyVersion(fastReplicaset(testcluster.BackendAuto, "a", "b")))
	ctx := testContext(t)
	slowDown(ctx, t, c.Instance("a"), 2*time.Second)

	wait := start(func() error { return c.Update(ctx, testcluster.SetLeader("r1", "b")) })
	time.Sleep(200 * time.Millisecond)

	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	begin := time.Now()
	require.ErrorIs(t, c.Update(short, testcluster.SetLeader("r1", "a")),
		context.DeadlineExceeded)
	require.Less(t, time.Since(begin), time.Second)

	require.NoError(t, wait())
	require.NoError(t, c.Update(ctx))
	require.False(t, isReadOnly(ctx, t, c.Instance("b")))
}

// TestUpdate_close checks that updates do not write files after Close.
func TestUpdate_close(t *testing.T) {
	t.Parallel()

	// It is a race, so there are several attempts.
	for idx := range 8 {
		spec := oneNode()
		spec.Name = fmt.Sprintf("%s/%d", t.Name(), idx)
		c, err := testcluster.New(spec)
		require.NoError(t, err)
		ctx := testContext(t)
		require.NoError(t, c.Start(ctx))

		var updates sync.WaitGroup
		for range 6 {
			updates.Add(1)
			go func() {
				defer updates.Done()
				for c.Update(ctx) == nil {
					continue
				}
			}()
		}
		time.Sleep(time.Duration(idx) * 10 * time.Millisecond)
		require.NoError(t, c.Close())
		updates.Wait()
		require.NoDirExists(t, c.Dir())
	}
}

// TestUpdate_refusedLate checks an option that passes the validation and is
// refused by some of the instances later. The others return to the previous
// configuration.
func TestUpdate_refusedLate(t *testing.T) {
	t.Parallel()

	spec := fastReplicaset(testcluster.BackendAuto, "a", "b")
	spec.Config["memtx"] = map[string]any{"memory": 1 << 27}
	spec.Require = []testcluster.Requirement{testcluster.MinVersion(3, 0)}
	c := testcluster.Run(t, spec)
	ctx := testContext(t)

	// The memory can't be decreased. Only the leader gets it, after the others
	// have been updated.
	err := c.Update(ctx, testcluster.SetConfig(map[string]any{
		"iproto": map[string]any{"readahead": 20000},
		"groups": map[string]any{"default": map[string]any{"replicasets": map[string]any{
			"r1": map[string]any{"instances": map[string]any{
				"a": map[string]any{"memtx": map[string]any{"memory": 1 << 26}},
			}},
		}}},
	}))
	require.ErrorContains(t, err, "cannot decrease memory size")
	require.NotContains(t, err.Error(), "failed to restore")
	for _, i := range c.Instances() {
		res, err := i.Eval(ctx, `return box.cfg.readahead`)
		require.NoError(t, err)
		require.NotEqualValues(t, 20000, res[0], "instance %s", i.Name())
	}
	require.NoError(t, c.Wait(ctx))
}

// TestUpdate_secrets checks that values of options are only in the
// configuration.
func TestUpdate_secrets(t *testing.T) {
	t.Parallel()

	spec := oneNode()
	spec.Require = []testcluster.Requirement{testcluster.MinVersion(3, 0)}
	c := testcluster.Run(t, spec)

	require.NoError(t, c.Update(testContext(t), testcluster.SetConfig(map[string]any{
		"credentials": map[string]any{"users": map[string]any{
			"alice": map[string]any{"password": "secret-value"},
		}},
	})))
	events, err := os.ReadFile(filepath.Join(c.Dir(), "events.jsonl"))
	require.NoError(t, err)
	require.NotContains(t, string(events), "secret-value")
	require.Contains(t, string(events), "SetConfig(credentials.users.alice.password)")
}

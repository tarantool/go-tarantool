package testcluster_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/testcluster"
)

// threeNodes is one cluster of three instances for several tests. Every test
// leaves it with all the instances running and "a" as the leader.
type threeNodes struct {
	*testcluster.Cluster

	next int
}

// put writes a new tuple on the leader and returns its key.
func (c *threeNodes) put(ctx context.Context, t *testing.T) int {
	t.Helper()

	c.next++
	_, err := c.Instance("a").Eval(ctx, `return api.put(...)`, c.next, "value")
	require.NoError(t, err)

	return c.next
}

func requireKey(ctx context.Context, t *testing.T, i *testcluster.Instance, key int) {
	t.Helper()

	res, err := i.Eval(ctx, `return api.get(...)`, key)
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.NotNil(t, res[0], "instance %s has no key %d", i.Name(), key)
}

func TestCluster(t *testing.T) {
	t.Parallel()

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()

		c := &threeNodes{Cluster: testcluster.Run(t, testcluster.Spec{
			App:         testcluster.Dir("testdata/app"),
			Init:        "init.lua",
			Replicasets: []testcluster.Replicaset{replicaset("r1", "a", "b", "c")},
			Backend:     backend,
			Config:      map[string]any{"replication": map[string]any{"timeout": 0.25}},
			BoxCfg:      map[string]any{"replication_timeout": 0.25},
			Ready: []testcluster.Condition{
				testcluster.FuncExists("api.get"),
				testcluster.LeaderIs("r1", "a"),
			},
		})}

		for _, test := range []struct {
			name string
			run  func(t *testing.T, c *threeNodes)
		}{
			{"replication", testReplication},
			{"identify", testIdentify},
			{"conditions", testConditions},
			{"replication failure", testReplicationFailure},
			{"no upstream", testNoUpstream},
			{"fixed target", testSyncedTarget},
			{"second writable", testSecondWritable},
			{"kill and restart", testKill},
			{"stop", testStop},
			{"restart without peers", testRestartWithoutPeers},
			{"pause", testPause},
			{"init script after a restart", testInitAfterRestart},
			{"wipe", testWipe},
			{"wipe leader", testWipeLeader},
			{"wipe while stopping", testWipeWhileStopping},
			{"wait log", testWaitLog},
			{"kill all", testKillAll},
			{"concurrent use", testConcurrentUse},
		} {
			ok := t.Run(test.name, func(t *testing.T) {
				test.run(t, c)
				require.NoError(t, c.Wait(testContext(t)))
			})
			// The others rely on the state of the cluster.
			require.True(t, ok)
		}
	})
}

func testReplication(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	key := c.put(ctx, t)

	require.NoError(t, c.Wait(ctx, testcluster.Synced("r1")))
	for _, i := range c.Instances() {
		requireKey(ctx, t, i, key)

		paths := i.Paths()
		require.Equal(t, filepath.Join(c.Dir(), i.Name()), paths.Dir)
		require.FileExists(t, paths.Log)
		snaps, err := filepath.Glob(filepath.Join(paths.Snap, "*.snap"))
		require.NoError(t, err)
		require.NotEmpty(t, snaps)
		xlogs, err := filepath.Glob(filepath.Join(paths.WAL, "*.xlog"))
		require.NoError(t, err)
		require.NotEmpty(t, xlogs)
	}

	// The next wait has its own target.
	synced := testcluster.Synced("r1")
	for range 5 {
		key = c.put(ctx, t)
		require.NoError(t, c.Wait(ctx, synced))
		requireKey(ctx, t, c.Instance("b"), key)
		requireKey(ctx, t, c.Instance("c"), key)
	}
}

func testIdentify(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	dialers := c.Dialers()
	require.Len(t, dialers, 3)

	for name, dialer := range dialers {
		conn, err := tarantool.Connect(ctx, dialer, tarantool.Opts{})
		require.NoError(t, err)

		got, err := c.Identify(ctx, conn)
		require.NoError(t, err)
		require.Equal(t, name, got)
		require.NoError(t, conn.Close())

		_, err = c.Identify(ctx, conn)
		require.ErrorContains(t, err, "failed to identify an instance")
	}

	require.PanicsWithValue(t,
		`testcluster: unknown instance "d", the known ones: ["a" "b" "c"]`,
		func() { c.Instance("d") })
}

func testConditions(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	leader := c.Instance("a")

	_, err := leader.Eval(ctx, `
        box.schema.func.create('persistent.func', {body = 'function() return 1 end'})
        box.schema.func.create('only.privileges')
    `)
	require.NoError(t, err)
	require.NoError(t, c.Wait(ctx, testcluster.FuncExists("persistent.func"),
		testcluster.FuncExists("box.schema.space.create")))

	for _, test := range []struct {
		name string
		cond testcluster.Condition
		want string
	}{
		{"no function", testcluster.FuncExists("api.none"), "there is no function api.none"},
		{"no table", testcluster.FuncExists("none.get"), "there is no function none.get"},
		{"not a table", testcluster.FuncExists("api.get.x"), "there is no function api.get.x"},
		{"no body", testcluster.FuncExists("only.privileges"),
			"there is no function only.privileges"},
		{"another leader", testcluster.LeaderIs("r1", "b"), "instance b: it is read-only"},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.ErrorContains(t, test.cond(ctx, c.Cluster), test.want)
		})
	}

	// The conditions have to be met at once.
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	polls := 0
	err = c.Wait(waitCtx, testcluster.FuncExists("api.get"),
		func(context.Context, *testcluster.Cluster) error {
			polls++
			if polls == 3 {
				cancel()
			}
			return fmt.Errorf("the reason of the poll %d", polls)
		})
	require.Equal(t, 3, polls)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "the reason of the poll 3")
	for _, i := range c.Instances() {
		require.ErrorContains(t, err, i.Paths().Log)
		// It is logged once, at the end of the start.
		require.ErrorContains(t, err, "scheduled next checkpoint")
	}

	// These errors are not worth waiting.
	require.ErrorContains(t, c.Wait(ctx, testcluster.Synced("r2")), `unknown replicaset "r2"`)
	require.ErrorContains(t, c.Wait(ctx, testcluster.LeaderIs("r2", "a")),
		`unknown replicaset "r2"`)
	require.ErrorContains(t, c.Wait(ctx, testcluster.LeaderIs("r1", "d")),
		`unknown instance "d"`)
	require.NoError(t, ctx.Err())
}

// breakReplica makes the replica b stop the replication on the tuple with the
// key. A restart repairs it.
func breakReplica(ctx context.Context, t *testing.T, c *threeNodes, key int) {
	t.Helper()

	_, err := c.Instance("b").Eval(ctx, `
        local key = ...
        box.space.kv:before_replace(function(_, new)
            if new ~= nil and new[1] == key then
                error('The replica is broken.')
            end
        end)
    `, key)
	require.NoError(t, err)
}

// waitReason waits until the cluster is unhealthy for a given reason.
func waitReason(ctx context.Context, t *testing.T, c *threeNodes, want string) {
	t.Helper()

	require.NoError(t, c.Wait(ctx, func(ctx context.Context, c *testcluster.Cluster) error {
		err := testcluster.Healthy(ctx, c)
		if err != nil && strings.Contains(err.Error(), want) {
			return nil
		}
		return fmt.Errorf("the default readiness does not say %q: %w", want, err)
	}))
}

func testReplicationFailure(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	breakReplica(ctx, t, c, c.next+1)
	key := c.put(ctx, t)

	waitReason(ctx, t, c, `instance b: the upstream to a is in the state "stopped"`)
	require.ErrorContains(t, testcluster.Synced("r1")(ctx, c.Cluster),
		"instance b: the vclock has LSN")

	require.NoError(t, c.Instance("b").Restart(ctx))
	require.NoError(t, c.Wait(ctx, testcluster.Synced("r1")))
	requireKey(ctx, t, c.Instance("b"), key)
}

func testNoUpstream(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)

	// It happens at the start, before the peer is registered. Here
	// the replication is really off, only the option is as it was.
	_, err := c.Instance("b").Eval(ctx, `
        local replication = box.cfg.replication
        box.cfg({replication = {}})
        rawset(box.cfg, 'replication', replication)
    `)
	require.NoError(t, err)

	require.ErrorContains(t, testcluster.Healthy(ctx, c.Cluster),
		"instance b: there is no upstream to a")
	require.NoError(t, c.Instance("b").Restart(ctx))
}

// testSyncedTarget checks that Synced does not wait for the changes made during
// the wait: a busy leader is always ahead.
func testSyncedTarget(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	c.put(ctx, t)
	require.NoError(t, c.Wait(ctx, testcluster.Synced("r1")))

	// The replica never gets the key.
	breakReplica(ctx, t, c, c.next+1)
	polls := 0
	require.NoError(t, c.Wait(ctx, testcluster.Synced("r1"),
		func(context.Context, *testcluster.Cluster) error {
			polls++
			if polls == 1 {
				c.put(ctx, t)
				return errors.New("check once more")
			}
			return nil
		}))
	require.ErrorContains(t, testcluster.Synced("r1")(ctx, c.Cluster), "the vclock has LSN")

	require.NoError(t, c.Instance("b").Restart(ctx))
}

func testSecondWritable(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	setReadOnly := func(value bool) {
		_, err := c.Instance("b").Eval(ctx, `box.cfg({read_only = ...})`, value)
		require.NoError(t, err)
	}

	setReadOnly(false)
	require.ErrorContains(t, testcluster.LeaderIs("r1", "a")(ctx, c.Cluster),
		"instance b: it is writable")
	setReadOnly(true)
	require.NoError(t, testcluster.LeaderIs("r1", "a")(ctx, c.Cluster))
}

func testKill(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	leader := c.Instance("a")
	key := c.put(ctx, t)
	require.NoError(t, c.Wait(ctx, testcluster.Synced("r1")))

	require.NoError(t, leader.Kill())
	require.NoError(t, leader.Kill(), "The second kill must be a no-op.")
	_, err := leader.Eval(ctx, `return 1`)
	require.ErrorContains(t, err, "instance a is stopped")
	require.ErrorContains(t, leader.Pause(), "instance a is stopped")
	require.ErrorContains(t, leader.Resume(), "instance a is stopped")

	// The rest of the cluster is available.
	require.NoError(t, c.Wait(ctx, testcluster.FuncExists("api.get")))
	requireKey(ctx, t, c.Instance("b"), key)

	require.NoError(t, leader.Restart(ctx))
	requireKey(ctx, t, leader, key)

	// A write proves that it is the leader again.
	require.NoError(t, c.Wait(ctx, testcluster.LeaderIs("r1", "a")))
	c.put(ctx, t)
}

// testInitAfterRestart checks that the init script of the leader does not run
// while the leader is still catching up with its peers, and so is read-only.
func testInitAfterRestart(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	leader := c.Instance("a")
	require.NoError(t, leader.Kill())

	// It takes much longer to apply that than to return from box.cfg.
	_, err := c.Instance("b").Eval(ctx, `
        box.cfg({read_only = false})
        for i = 1, 50 do
            box.begin()
            for j = 1, 1000 do
                box.space.kv:replace({1000000 + i * 1000 + j, 'value'})
            end
            box.commit()
        end
        box.cfg({read_only = true})
    `)
	require.NoError(t, err)

	require.NoError(t, leader.Restart(ctx))
	res, err := leader.Eval(ctx, `return was_read_only`)
	require.NoError(t, err)
	require.Equal(t, []any{false}, res)
	require.NoError(t, c.Wait(ctx, testcluster.LeaderIs("r1", "a"), testcluster.Synced("r1")))
}

func testStop(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	replica := c.Instance("b")

	conn, err := tarantool.Connect(ctx, replica.Dialer(), tarantool.Opts{})
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	require.NoError(t, replica.Stop(ctx))
	require.NoError(t, replica.Stop(ctx), "The second stop must be a no-op.")
	_, err = tarantool.Connect(ctx, replica.Dialer(), tarantool.Opts{})
	require.Error(t, err)

	// The wait for the others is still possible.
	key := c.put(ctx, t)
	require.NoError(t, c.Wait(ctx, testcluster.Synced("r1")))
	requireKey(ctx, t, c.Instance("c"), key)

	// The replica gets the changes it has missed.
	require.NoError(t, replica.Restart(ctx))
	require.NoError(t, c.Wait(ctx, testcluster.Synced("r1")))
	requireKey(ctx, t, replica, key)
}

// testRestartWithoutPeers checks that unavailable peers do not make a restart
// last for replication_connect_timeout.
func testRestartWithoutPeers(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	leader := c.Instance("a")
	key := c.put(ctx, t)

	require.NoError(t, c.Instance("b").Kill())
	require.NoError(t, c.Instance("c").Pause())

	// It is less than the default timeout.
	restartCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	start := time.Now()
	require.NoError(t, leader.Restart(restartCtx))
	t.Logf("Restarted in %s.", time.Since(start))
	require.NotContains(t, leader.LogTail(), "still an orphan")
	requireKey(ctx, t, leader, key)
	require.NoError(t, c.Wait(ctx, testcluster.LeaderIs("r1", "a")))
	c.put(ctx, t)

	require.NoError(t, c.Instance("c").Resume())
	require.NoError(t, c.Instance("b").Restart(ctx))
}

func testPause(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	replica := c.Instance("c")

	conn, err := tarantool.Connect(ctx, replica.Dialer(), tarantool.Opts{})
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	require.NoError(t, replica.Pause())

	pingCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	_, err = conn.Do(tarantool.NewPingRequest().Context(pingCtx)).Get()
	require.Error(t, err)
	require.ErrorIs(t, pingCtx.Err(), context.DeadlineExceeded)

	evalCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	_, err = replica.Eval(evalCtx, `return 1`)
	require.Error(t, err)

	// The wait for the others is still possible.
	key := c.put(ctx, t)
	require.NoError(t, c.Wait(ctx))
	require.NoError(t, c.Wait(ctx, testcluster.Synced("r1")))
	requireKey(ctx, t, c.Instance("b"), key)

	require.NoError(t, replica.Resume())
	_, err = conn.Do(tarantool.NewPingRequest().Context(ctx)).Get()
	require.NoError(t, err, "The connection must survive the pause.")
	require.NoError(t, c.Wait(ctx, testcluster.Synced("r1")))
	requireKey(ctx, t, replica, key)
}

func testWipe(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	replica := c.Instance("b")
	key := c.put(ctx, t)

	require.ErrorContains(t, replica.Wipe(), "it is not stopped")
	require.NoError(t, replica.Kill())
	require.NoError(t, replica.Wipe())
	require.NoDirExists(t, replica.Paths().Snap)
	require.NoDirExists(t, replica.Paths().WAL)
	require.FileExists(t, replica.Paths().Log)

	require.NoError(t, replica.Restart(ctx))
	requireKey(ctx, t, replica, key)
}

// testWipeLeader checks that the leader can join its replicaset again, while
// nobody else is writable to register a new instance.
func testWipeLeader(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	leader := c.Instance("a")
	key := c.put(ctx, t)
	require.NoError(t, c.Wait(ctx, testcluster.Synced("r1")))

	require.NoError(t, leader.Stop(ctx))
	require.NoError(t, leader.Wipe())
	require.NoError(t, leader.Restart(ctx))
	requireKey(ctx, t, leader, key)

	require.NoError(t, c.Wait(ctx, testcluster.Healthy, testcluster.LeaderIs("r1", "a")))
	key = c.put(ctx, t)
	require.NoError(t, c.Wait(ctx, testcluster.Synced("r1")))
	requireKey(ctx, t, c.Instance("c"), key)
}

func testWipeWhileStopping(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	replica := c.Instance("b")
	allow := filepath.Join(t.TempDir(), "allow")
	_, err := replica.Eval(ctx, `
        local allow = ...
        box.ctl.set_on_shutdown_timeout(60)
        box.ctl.on_shutdown(function()
            require('log').info('The shutdown has begun.')
            while not require('fio').path.exists(allow) do
                require('fiber').sleep(0.01)
            end
        end)
    `, allow)
	require.NoError(t, err)

	stopped := make(chan error, 1)
	go func() { stopped <- replica.Stop(ctx) }()

	require.NoError(t, replica.WaitLog(ctx, regexp.MustCompile("The shutdown has begun")))
	require.ErrorContains(t, replica.Wipe(), "it is not stopped")
	require.DirExists(t, replica.Paths().Snap)

	require.NoError(t, os.WriteFile(allow, nil, 0o600))
	require.NoError(t, <-stopped)
	require.NoError(t, replica.Restart(ctx))
}

func testWaitLog(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	replica := c.Instance("b")
	logLine := func(text string) {
		_, err := replica.Eval(ctx, `require('log').info(...)`, text)
		require.NoError(t, err)
	}
	re := regexp.MustCompile("needle")

	logLine("The first needle.")
	require.NoError(t, replica.WaitLog(ctx, re))
	require.Contains(t, replica.LogTail(), "The first needle.")

	// The same line does not match again.
	shortCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, replica.WaitLog(shortCtx, re), context.DeadlineExceeded)

	logLine("The second needle.")
	require.NoError(t, replica.WaitLog(ctx, re))

	// Lines of the previous run do not match.
	logLine("The third needle.")
	require.NoError(t, replica.Restart(ctx))
	require.NoError(t, replica.Stop(ctx))
	err := replica.WaitLog(ctx, re)
	require.ErrorContains(t, err, "the process has exited")
	require.NoError(t, replica.Restart(ctx))
}

func testKillAll(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	key := c.put(ctx, t)
	require.NoError(t, c.Wait(ctx, testcluster.Synced("r1")))

	for _, i := range c.Instances() {
		require.NoError(t, i.Kill())
	}
	require.ErrorContains(t, testcluster.Synced("r1")(ctx, c.Cluster),
		"there are no running instances")

	// The first one starts alone.
	for _, i := range c.Instances() {
		require.NoError(t, i.Restart(ctx))
		requireKey(ctx, t, i, key)
	}
}

// testConcurrentUse is for the race detector mostly.
func testConcurrentUse(t *testing.T, c *threeNodes) {
	t.Helper()

	ctx := testContext(t)
	victim := c.Instance("b")

	chaosCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	for _, action := range []func(){
		// The errors are expected: the actions disturb each other.
		func() { _ = victim.Pause(); _ = victim.Resume() },
		func() { _, _ = victim.Eval(chaosCtx, `return 1`) },
		func() { _ = victim.LogTail(); _ = c.Dialers() },
		func() { _ = victim.Wipe() }, // It never deletes the data of a running instance.
	} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for chaosCtx.Err() == nil {
				action()
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer cancel()
		for range 2 {
			_ = victim.Kill()
			_ = victim.Restart(ctx)
		}
	}()

	// A requested stop is never taken for a crash.
	err := c.Wait(chaosCtx, func(ctx context.Context, _ *testcluster.Cluster) error {
		return errors.New("wait until the end")
	})
	require.ErrorIs(t, err, context.Canceled)
	wg.Wait()

	require.NoError(t, victim.Restart(ctx))
}

func TestCluster_severalReplicasets(t *testing.T) {
	t.Parallel()

	storages := replicaset("storages", "s1", "s2")
	storages.Leader = "s2"

	c := testcluster.Run(t, anyVersion(testcluster.Spec{
		Replicasets: []testcluster.Replicaset{storages, replicaset("routers", "r1")},
	}))

	require.NoError(t, c.Wait(testContext(t),
		testcluster.LeaderIs("storages", "s2"), testcluster.LeaderIs("routers", "r1"),
		testcluster.Synced("storages"), testcluster.Synced("routers")))
}

func TestCluster_options(t *testing.T) {
	t.Parallel()

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()
		ctx := testContext(t)

		c := testcluster.Run(t, testcluster.Spec{
			App: writeApp(t, map[string]string{
				"src/init.lua": `
                    rawset(_G, 'near', require('near'))
                    rawset(_G, 'rock', require('rock'))
                `,
				"src/near.lua":                     `return 'near'`,
				".rocks/share/tarantool/rock.lua":  `return 'rock'`,
				".rocks/share/tarantool/other.lua": `return 'other'`,
			}),
			Init:        "src/init.lua",
			Replicasets: []testcluster.Replicaset{replicaset("r", "a")},
			Config: map[string]any{
				"memtx": map[string]int{"max_tuple_size": 2000000},
				"app":   map[string]any{"cfg": map[string]any{"x": 1}},
				// There is no such space, so the status is "check_warnings".
				"credentials": map[string]any{"users": map[string]any{"reader": map[string]any{
					"privileges": []any{map[string]any{
						"permissions": []string{"read"}, "spaces": []string{"none"},
					}},
				}}},
			},
			BoxCfg:  map[string]any{"memtx_max_tuple_size": 2000000},
			Backend: backend,
		})

		res, err := c.Instance("a").Eval(ctx,
			`return near, rock, require('other'), box.cfg.memtx_max_tuple_size,
                box.cfg.replication_connect_timeout`)
		require.NoError(t, err)
		require.Len(t, res, 5)
		require.Equal(t, []any{"near", "rock", "other"}, res[:3])
		require.EqualValues(t, 2000000, res[3])
		require.EqualValues(t, 30, res[4], "The first start must be patient.")

		require.NoError(t, c.Instance("a").Restart(ctx))
		res, err = c.Instance("a").Eval(ctx, `return box.cfg.replication_connect_timeout`)
		require.NoError(t, err)
		require.Equal(t, []any{0.5}, res)

		if backend == testcluster.BackendConfig {
			res, err = c.Instance("a").Eval(ctx,
				`return require('config'):info().status, require('config'):get('app.cfg.x')`)
			require.NoError(t, err)
			require.Equal(t, "check_warnings", res[0])
			require.EqualValues(t, 1, res[1])
		}
	})
}

func TestCluster_connectTimeoutOfUser(t *testing.T) {
	t.Parallel()

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()
		ctx := testContext(t)

		c := testcluster.Run(t, testcluster.Spec{
			Replicasets: []testcluster.Replicaset{replicaset("r", "a")},
			Config: map[string]any{"groups": map[string]any{"default": map[string]any{
				"replication": map[string]any{"connect_timeout": 7},
			}}},
			BoxCfg:  map[string]any{"replication_connect_timeout": 7},
			Backend: backend,
		})

		require.NoError(t, c.Instance("a").Restart(ctx))
		res, err := c.Instance("a").Eval(ctx, `return box.cfg.replication_connect_timeout`)
		require.NoError(t, err)
		require.Len(t, res, 1)
		require.EqualValues(t, 7, res[0])
	})
}

func TestCluster_election(t *testing.T) {
	t.Parallel()

	c := testcluster.Run(t, testcluster.Spec{
		Replicasets: []testcluster.Replicaset{replicaset("r", "a", "b", "c")},
		Config: map[string]any{
			"replication": map[string]any{"failover": "election"},
		},
		BoxCfg: map[string]any{"election_mode": "candidate"},
	})

	// Any instance can win.
	require.NoError(t, c.Wait(testContext(t),
		func(ctx context.Context, c *testcluster.Cluster) error {
			var err error
			for _, name := range []string{"a", "b", "c"} {
				if err = testcluster.LeaderIs("r", name)(ctx, c); err == nil {
					return nil
				}
			}
			return err
		}, testcluster.Synced("r")))
}

func TestCluster_crash(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	c := testcluster.Run(t, anyVersion(testcluster.Spec{
		Replicasets: []testcluster.Replicaset{replicaset("r", "a", "b")},
	}))
	victim := c.Instance("b")

	// The condition blocks, so it can't notice the crash itself.
	err := c.Wait(ctx, func(ctx context.Context, _ *testcluster.Cluster) error {
		crash(ctx, victim)
		<-ctx.Done()
		return ctx.Err()
	})
	require.NoError(t, ctx.Err(), "The crash must be reported at once.")
	require.ErrorContains(t, err, "instance b has exited on its own: exit status 3")
	require.ErrorContains(t, err, "Something is wrong.")
	require.NotContains(t, err.Error(), "instance a has exited")
	// The cause may be on another instance.
	require.ErrorContains(t, err, "--- The end of the log of a ")

	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, 3, exitErr.ExitCode())

	// It is reported until the test handles it.
	require.ErrorContains(t, c.Wait(ctx), "exit status 3")
	_, err = victim.Eval(ctx, `return 1`)
	require.ErrorContains(t, err, "exit status 3")
	require.ErrorContains(t, victim.Pause(), "exit status 3")

	// The crash of a peer does not prevent a restart.
	require.NoError(t, c.Instance("a").Restart(ctx))

	err = victim.Kill()
	require.ErrorContains(t, err, "exit status 3")
	require.ErrorContains(t, err, "Something is wrong.")
	require.NoError(t, victim.Kill())
	require.NoError(t, c.Wait(ctx))

	require.NoError(t, victim.Restart(ctx))
	require.NoError(t, c.Wait(ctx))
}

func TestCluster_parallel(t *testing.T) {
	t.Parallel()

	// The names of the instances are the same.
	spec := anyVersion(testcluster.Spec{
		Name:        "parallel",
		Replicasets: []testcluster.Replicaset{replicaset("r", "a", "b")},
	})

	var (
		wg       sync.WaitGroup
		clusters [2]*testcluster.Cluster
		errs     [2]error
	)
	for idx := range clusters {
		c, err := testcluster.New(spec)
		require.NoError(t, err)
		defer func() { require.NoError(t, c.Close()) }()
		clusters[idx] = c

		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[idx] = c.Start(context.Background())
		}()
	}
	wg.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.NotEqual(t, clusters[0].Dir(), clusters[1].Dir())

	ctx := testContext(t)
	_, err := clusters[0].Instance("a").Eval(ctx, `box.schema.space.create('test')`)
	require.NoError(t, err)

	for idx, want := range []bool{true, false} {
		require.NoError(t, clusters[idx].Wait(ctx, testcluster.Synced("r")))
		res, err := clusters[idx].Instance("b").Eval(ctx, `return box.space.test ~= nil`)
		require.NoError(t, err)
		require.Equal(t, []any{want}, res)
	}
}

func TestCluster_lifecycle(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	c, err := testcluster.New(anyVersion(testcluster.Spec{
		Name:        t.Name(),
		Replicasets: []testcluster.Replicaset{replicaset("r", "a")},
	}))
	require.NoError(t, err)

	instance := c.Instance("a")
	require.ErrorContains(t, c.Wait(ctx), "the cluster is not running")
	require.ErrorContains(t, instance.WaitLog(ctx, regexp.MustCompile(".")),
		"has not been started")
	require.Empty(t, instance.LogTail())
	require.NoError(t, instance.Kill())
	require.ErrorContains(t, instance.Restart(ctx), "it has not been started")
	require.NoDirExists(t, instance.Paths().Dir)

	require.NoError(t, c.Start(ctx))
	require.ErrorContains(t, c.Start(ctx), "Start has already been called")

	// It is run only by a graceful stop.
	_, err = instance.Eval(ctx, `
        box.ctl.on_shutdown(function() require('log').info('The stop is graceful.') end)
    `)
	require.NoError(t, err)

	// A paused instance is stopped too.
	require.NoError(t, instance.Pause())
	require.NoError(t, c.Close(testcluster.KeepIf(true)))
	require.NoError(t, c.Close())
	require.DirExists(t, c.Dir())
	require.NoFileExists(t, instance.Paths().Socket)
	require.Contains(t, instance.LogTail(), "The stop is graceful.")

	require.ErrorContains(t, instance.Restart(ctx), "the cluster is closed")
	require.ErrorContains(t, c.Wait(ctx), "the cluster is not running")
	removeFiles(t, c.Dir())
}

// TestWait_interrupted checks that Wait does not poll conditions that can't be
// met any more. The conditions block to let other goroutines work.
func TestWait_interrupted(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	spec := oneNode()
	spec.Name = t.Name()
	c, err := testcluster.New(spec)
	require.NoError(t, err)
	defer func() { _ = c.Close() }()
	require.NoError(t, c.Start(ctx))
	instance := c.Instance("a")

	// The crash is handled before the condition returns.
	err = c.Wait(ctx, func(ctx context.Context, _ *testcluster.Cluster) error {
		crash(ctx, instance)
		for {
			if err := instance.Restart(testContext(t)); err != nil {
				return err
			}
			return errors.New("the instance has been restarted")
		}
	})
	require.NoError(t, ctx.Err())
	require.ErrorContains(t, err, "instance a has exited on its own: exit status 3")
	require.NoError(t, c.Wait(ctx), "An old crash must not affect a new wait.")

	started := make(chan struct{})
	var once sync.Once
	interrupted := make(chan error, 1)
	go func() {
		interrupted <- c.Wait(ctx, func(ctx context.Context, _ *testcluster.Cluster) error {
			once.Do(func() { close(started) })
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	<-started
	require.NoError(t, c.Close())
	require.ErrorContains(t, <-interrupted, "the cluster has been closed")
	require.NoError(t, ctx.Err())
}

// TestStart_scriptInProgress checks that an instance is not ready until the
// init script has finished.
func TestStart_scriptInProgress(t *testing.T) {
	t.Parallel()

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()

		ctx := testContext(t)
		spec := oneNode()
		spec.Name = t.Name()
		spec.Backend = backend
		spec.Init = "init.lua"
		spec.App = writeApp(t, map[string]string{"init.lua": `
            rawset(_G, 'state', 'waiting')
            while rawget(_G, 'state') ~= 'allowed' do
                require('fiber').sleep(0.01)
            end
        `})

		c, err := testcluster.New(spec)
		require.NoError(t, err)
		defer func() { require.NoError(t, c.Close()) }()

		started := make(chan error, 1)
		go func() { started <- c.Start(ctx) }()

		instance := c.Instance("a")
		require.Eventually(t, func() bool {
			res, err := instance.Eval(ctx, `return rawget(_G, 'state'), box.info.status`)
			return err == nil && res[0] == "waiting" && res[1] == "running"
		}, waitTimeout, 10*time.Millisecond)

		require.Error(t, testcluster.Healthy(ctx, c))
		require.Empty(t, started)

		_, err = instance.Eval(ctx, `rawset(_G, 'state', 'allowed')`)
		require.NoError(t, err)
		require.NoError(t, <-started)
	})
}

// TestCluster_environment is not parallel because of the environment.
func TestCluster_environment(t *testing.T) {
	t.Setenv("TT_WAL_MODE", "none")
	t.Setenv("TESTCLUSTER_VARIABLE", "value")

	c := testcluster.Run(t, oneNode())
	res, err := c.Instance("a").Eval(testContext(t),
		`return box.cfg.wal_mode, os.getenv('TT_WAL_MODE'), os.getenv('TESTCLUSTER_VARIABLE')`)
	require.NoError(t, err)
	require.Equal(t, []any{"write", nil, "value"}, res)
}

func TestCluster_startTimeout(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		timeout time.Duration
		cancel  bool
		err     error
		reason  string
	}{
		// It is too short even for a start of the process.
		{"timeout", time.Millisecond, false, context.DeadlineExceeded, "instance a: "},
		{"context", 0, true, context.Canceled, "there is no function never"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(testContext(t))
			defer cancel()

			spec := oneNode()
			spec.Name = t.Name()
			spec.Ready = []testcluster.Condition{
				func(ctx context.Context, c *testcluster.Cluster) error {
					if test.cancel {
						defer cancel()
					}
					return testcluster.FuncExists("never")(ctx, c)
				},
			}
			spec.StartTimeout = test.timeout
			c, err := testcluster.New(spec)
			require.NoError(t, err)

			err = c.Start(ctx)
			require.ErrorIs(t, err, test.err)
			require.ErrorContains(t, err, c.Dir())
			require.ErrorContains(t, err, test.reason)
			require.ErrorContains(t, err, "--- The end of the log of a")

			// It is possible only without a process.
			require.NoError(t, c.Instance("a").Wipe())
			require.ErrorContains(t, c.Instance("a").Restart(testContext(t)),
				"the cluster is closed")

			require.NoError(t, c.Close())
			require.FileExists(t, c.Instance("a").Paths().Log,
				"A failed start must keep the files.")
			removeFiles(t, c.Dir())
		})
	}
}

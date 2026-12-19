package pool

import (
	"context"
	"fmt"
	"iter"
	"net"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
	v3pool "github.com/tarantool/go-tarantool/v3/pool"
	"github.com/tarantool/go-tarantool/v3/test_helpers"
)

// These tests need the tarantool binary and are skipped without it.

type tntInstance struct {
	addr   string
	dialer tarantool.NetDialer
	inst   *test_helpers.TarantoolInstance
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}

func startTarantool(t *testing.T) *tntInstance {
	t.Helper()
	if _, err := exec.LookPath("tarantool"); err != nil {
		t.Skip("tarantool is not found")
	}

	script, err := filepath.Abs(filepath.Join("testdata", "config.lua"))
	require.NoError(t, err)

	addr := freeAddr(t)
	dialer := tarantool.NetDialer{Address: addr, User: "test", Password: "test"}
	inst, err := test_helpers.StartTarantool(test_helpers.StartOpts{
		Listen:       addr,
		Dialer:       dialer,
		InitScript:   script,
		WaitStart:    100 * time.Millisecond,
		ConnectRetry: 20,
		RetryTimeout: 250 * time.Millisecond,
	})
	require.NoError(t, err)

	ti := &tntInstance{addr: addr, dialer: dialer, inst: inst}
	t.Cleanup(func() { test_helpers.StopTarantoolWithCleanup(ti.inst) })
	return ti
}

// skipWithoutWatchers skips a test that needs box.status pushes or
// box.broadcast: watchers appeared in Tarantool 2.10.
func skipWithoutWatchers(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("tarantool"); err != nil {
		t.Skip("tarantool is not found")
	}
	test_helpers.SkipIfLess(t, "watchers are not supported", 2, 10, 0)
}

func setRO(t *testing.T, ti *tntInstance, ro bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, test_helpers.SetInstanceRO(ctx, ti.dialer, tarantool.Opts{}, ro))
}

func instanceOf(name string, ti *tntInstance) Instance[zone] {
	return Instance[zone]{
		Name:   name,
		Dialer: ti.dialer,
		Opts:   tarantool.Opts{Timeout: 5 * time.Second},
	}
}

// listenOf returns the listen address of the instance that served the
// request.
func listenOf(t *testing.T, fut tarantool.Future) string {
	t.Helper()
	var res []string
	require.NoError(t, fut.GetTyped(&res))
	require.Len(t, res, 1)
	return res[0]
}

func evalListen() tarantool.Request {
	return tarantool.NewEvalRequest("return box.cfg.listen")
}

func TestIntegration_RoutesByRole(t *testing.T) {
	master := startTarantool(t)
	replica := startTarantool(t)
	setRO(t, replica, true)

	p, err := New(Opts[zone]{}, instanceOf("master", master), instanceOf("replica", replica))
	require.NoError(t, err)
	defer func() { _ = p.Close() }()

	ctx := waitCtx(t)
	require.NoError(t, p.WaitFor(ctx, AllReady[zone]))

	sum := p.Summary()
	assert.Equal(t, 2, sum.Ready)
	assert.Equal(t, []string{"master"}, sum.Masters)
	assert.True(t, p.IsReady(ModeRW))

	for range 3 {
		assert.Equal(t, master.addr, listenOf(t, p.Do(evalListen(), ModeRW)))
		assert.Equal(t, replica.addr, listenOf(t, p.Do(evalListen(), ModeRO)))
		assert.Equal(t, replica.addr, listenOf(t, p.Do(evalListen(), ModePreferRO)))
	}
	assert.Equal(t, replica.addr, listenOf(t, p.DoOn(evalListen(), "replica")))
	assert.Equal(t, master.addr,
		listenOf(t, p.Doer(Route{Mode: ModeRW}).Do(evalListen())))

	st, ok := p.Instance("master")
	require.True(t, ok)
	assert.Equal(t, HealthReady, st.Health)
	assert.Equal(t, RoleMaster, st.Role)
	assert.False(t, st.ConnectedAt.IsZero())
	assert.Positive(t, st.CheckLatency)
	// Tarantool before 2.10 does not support IPROTO_ID, so its protocol
	// version is zero.
	if old, err := test_helpers.IsTarantoolVersionLess(2, 10, 0); err == nil && !old {
		assert.NotZero(t, st.Server.Protocol.Version)
	}
}

func TestIntegration_RoleChangeIsPushed(t *testing.T) {
	skipWithoutWatchers(t)
	a := startTarantool(t)
	b := startTarantool(t)
	setRO(t, b, true)

	// A long check interval: a role change must arrive by box.status push.
	p, err := New(Opts[zone]{CheckInterval: time.Hour},
		instanceOf("a", a), instanceOf("b", b))
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))

	var mu sync.Mutex
	var changed []string
	cancel := p.Subscribe(func(ev Event[zone]) {
		if ev.Kind == EventRoleChanged {
			mu.Lock()
			changed = append(changed, fmt.Sprintf("%s:%s", ev.Name, ev.New.Role))
			mu.Unlock()
		}
	})
	defer cancel()

	setRO(t, a, true)
	setRO(t, b, false)

	assert.Eventually(t, func() bool {
		st, _ := p.Instance("b")
		return st.Role == RoleMaster
	}, 5*time.Second, 20*time.Millisecond)
	assert.Equal(t, b.addr, listenOf(t, p.Do(evalListen(), ModeRW)))

	assert.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return assert.ObjectsAreEqual([]string{"a:replica", "b:master"}, changed) ||
			assert.ObjectsAreEqual([]string{"b:master", "a:replica"}, changed)
	}, time.Second, 20*time.Millisecond)
}

func TestIntegration_RefreshRechecksRole(t *testing.T) {
	a := startTarantool(t)
	p, err := New(Opts[zone]{CheckInterval: time.Hour, Detector: pollOnly{}},
		instanceOf("a", a))
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	require.NoError(t, p.WaitReady(waitCtx(t), ModeRW))

	setRO(t, a, true)
	time.Sleep(100 * time.Millisecond)
	st, _ := p.Instance("a")
	assert.Equal(t, RoleMaster, st.Role, "no push and no periodic check yet")

	require.NoError(t, p.Refresh("a"))
	assert.Eventually(t, func() bool {
		st, _ := p.Instance("a")
		return st.Role == RoleReplica
	}, 5*time.Second, 20*time.Millisecond)
}

// pollOnly hides the RoleWatcher implementation of BoxStatusDetector.
type pollOnly struct{}

func (pollOnly) Detect(ctx context.Context, conn *tarantool.Connection) (Role, error) {
	return BoxStatusDetector{}.Detect(ctx, conn)
}

func TestIntegration_InstanceRestart(t *testing.T) {
	a := startTarantool(t)
	p, err := New(Opts[zone]{
		CheckInterval: 100 * time.Millisecond,
		Reconnect:     ExponentialBackoff{Min: 50 * time.Millisecond, Max: 200 * time.Millisecond},
	}, instanceOf("a", a))
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	require.NoError(t, p.WaitReady(waitCtx(t), ModeRW))

	require.NoError(t, a.inst.Stop())
	require.NoError(t, p.WaitFor(waitCtx(t), func(states iter.Seq[InstanceState[zone]]) bool {
		for st := range states {
			return st.Health == HealthDown
		}
		return false
	}))
	_, err = p.Do(evalListen(), ModeRW).Get()
	require.ErrorIs(t, err, ErrNoInstance)

	require.NoError(t, test_helpers.RestartTarantool(a.inst))
	require.NoError(t, p.WaitReady(waitCtx(t), ModeRW))
	assert.Equal(t, a.addr, listenOf(t, p.Do(evalListen(), ModeRW)))

	st, _ := p.Instance("a")
	assert.GreaterOrEqual(t, st.Attempts, uint64(2))
	assert.Equal(t, uint32(0), st.Failures)
}

func TestIntegration_DeactivateActivate(t *testing.T) {
	a := startTarantool(t)
	p, err := New(Opts[zone]{}, instanceOf("a", a))
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	require.NoError(t, p.WaitReady(waitCtx(t), ModeRW))

	require.NoError(t, p.Deactivate(waitCtx(t)))
	assert.Equal(t, 1, p.Summary().Parked)
	_, err = p.Do(evalListen(), ModeRW).Get()
	require.ErrorIs(t, err, ErrDeactivated)

	require.NoError(t, p.Activate(waitCtx(t)))
	assert.Equal(t, a.addr, listenOf(t, p.Do(evalListen(), ModeRW)))
}

func TestIntegration_SwitchBetweenPools(t *testing.T) {
	dc1 := startTarantool(t)
	dc2 := startTarantool(t)

	p1, err := New(Opts[zone]{}, instanceOf("dc1-a", dc1))
	require.NoError(t, err)
	defer func() { _ = p1.Close() }()
	p2, err := New(Opts[zone]{}, instanceOf("dc2-a", dc2))
	require.NoError(t, err)
	defer func() { _ = p2.Close() }()

	src := NewManualSource("dc1")
	sw, err := NewSwitch(map[string]*Pool[zone]{"dc1": p1, "dc2": p2}, src,
		SwitchOpts[*Pool[zone]]{})
	require.NoError(t, err)
	defer func() { _ = sw.Close() }()

	_, err = sw.WaitActive(waitCtx(t))
	require.NoError(t, err)

	served := func() string {
		var addr string
		require.NoError(t, sw.Do(waitCtx(t), func(_ string, p *Pool[zone]) error {
			addr = listenOf(t, p.Do(evalListen(), ModeRW))
			return nil
		}))
		return addr
	}

	assert.Equal(t, dc1.addr, served())
	assert.Eventually(t, func() bool { return p2.Summary().Parked == 1 },
		5*time.Second, 20*time.Millisecond, "the passive pool is parked")

	src.Set("dc2")
	assert.Eventually(t, func() bool {
		name, ok := sw.Active()
		return ok && name == "dc2"
	}, 10*time.Second, 20*time.Millisecond)
	assert.Equal(t, dc2.addr, served())
	assert.Eventually(t, func() bool { return p1.Summary().Parked == 1 },
		5*time.Second, 20*time.Millisecond, "the previous pool is parked")
}

func broadcastListen(t *testing.T, ti *tntInstance, suffix string) {
	t.Helper()
	conn, err := tarantool.Connect(waitCtx(t), ti.dialer, tarantool.Opts{Timeout: 5 * time.Second})
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	_, err = conn.Do(tarantool.NewEvalRequest(
		"box.broadcast('test.key', box.cfg.listen .. ...)").Args([]any{suffix})).Get()
	require.NoError(t, err)
}

type watchLog struct {
	mu     sync.Mutex
	values map[string]bool
}

func (l *watchLog) callback(ev tarantool.WatchEvent) {
	if s, ok := ev.Value.(string); ok {
		l.mu.Lock()
		l.values[s] = true
		l.mu.Unlock()
	}
}

func (l *watchLog) has(value string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.values[value]
}

func TestIntegration_WatcherFollowsMaster(t *testing.T) {
	skipWithoutWatchers(t)
	a := startTarantool(t)
	b := startTarantool(t)
	setRO(t, b, true)
	broadcastListen(t, a, ":1")
	broadcastListen(t, b, ":1")

	p, err := New(Opts[zone]{}, instanceOf("a", a), instanceOf("b", b))
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))

	rw := &watchLog{values: map[string]bool{}}
	rwWatcher, err := p.NewWatcher("test.key", rw.callback, ModeRW)
	require.NoError(t, err)
	defer rwWatcher.Unregister()

	all := &watchLog{values: map[string]bool{}}
	allWatcher, err := p.NewWatcher("test.key", all.callback, ModeAny)
	require.NoError(t, err)

	waitHas := func(l *watchLog, value string) {
		t.Helper()
		assert.Eventually(t, func() bool { return l.has(value) },
			5*time.Second, 20*time.Millisecond, "no %q", value)
	}

	waitHas(rw, a.addr+":1")
	waitHas(all, a.addr+":1")
	waitHas(all, b.addr+":1")
	assert.False(t, rw.has(b.addr+":1"), "the replica is not watched in ModeRW")

	// The watcher follows the master.
	setRO(t, a, true)
	setRO(t, b, false)
	assert.Eventually(t, func() bool {
		st, _ := p.Instance("b")
		return st.Role == RoleMaster
	}, 5*time.Second, 20*time.Millisecond)
	waitHas(rw, b.addr+":1")

	broadcastListen(t, a, ":2")
	broadcastListen(t, b, ":2")
	waitHas(rw, b.addr+":2")
	waitHas(all, a.addr+":2")
	time.Sleep(100 * time.Millisecond)
	assert.False(t, rw.has(a.addr+":2"), "the old master is not watched anymore")

	// No events after Unregister.
	allWatcher.Unregister()
	allWatcher.Unregister()
	broadcastListen(t, b, ":3")
	waitHas(rw, b.addr+":3")
	assert.False(t, all.has(b.addr+":3"))
}

func TestIntegration_WatcherOnLateInstance(t *testing.T) {
	skipWithoutWatchers(t)
	a := startTarantool(t)
	broadcastListen(t, a, ":late")

	p, err := New(Opts[zone]{})
	require.NoError(t, err)
	defer func() { _ = p.Close() }()

	l := &watchLog{values: map[string]bool{}}
	w, err := p.NewWatcher("test.key", l.callback, ModeAny)
	require.NoError(t, err)
	defer w.Unregister()

	require.NoError(t, p.Add(instanceOf("a", a)))
	assert.Eventually(t, func() bool { return l.has(a.addr + ":late") },
		5*time.Second, 20*time.Millisecond)
}

func TestIntegration_InFlight(t *testing.T) {
	a := startTarantool(t)
	p, err := New(Opts[zone]{}, instanceOf("a", a))
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	require.NoError(t, p.WaitReady(waitCtx(t), ModeRW))

	// InFlight counts the pool's own role checks too, so compare it with
	// zero eventually rather than right away.
	idle := func() bool {
		st, _ := p.Instance("a")
		return st.InFlight == 0
	}
	assert.Eventually(t, idle, time.Second, 10*time.Millisecond)

	fut := p.Do(tarantool.NewEvalRequest("require('fiber').sleep(0.5)"), ModeRW)
	assert.Eventually(t, func() bool {
		st, _ := p.Instance("a")
		return st.InFlight >= 1 && p.Summary().InFlight >= 1
	}, time.Second, 10*time.Millisecond)

	_, err = fut.Get()
	require.NoError(t, err)
	assert.Eventually(t, idle, time.Second, 10*time.Millisecond)
}

// freeze blocks the transaction thread of the instance for the duration
// without yielding, so it accepts connections but does not answer requests.
func freeze(t *testing.T, ti *tntInstance, d time.Duration) tarantool.Future {
	t.Helper()
	conn, err := tarantool.Connect(waitCtx(t), ti.dialer, tarantool.Opts{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return conn.Do(tarantool.NewEvalRequest(`
		local clock = require('clock')
		local deadline = clock.monotonic() + ...
		while clock.monotonic() < deadline do end
	`).Args([]any{d.Seconds()}))
}

// TestIntegration_HungInstanceDoesNotBlockOthers is the scenario that stops
// the whole go-tarantool v3 pool: a role check of one instance hangs, and
// the pool does not see role changes of other instances meanwhile.
func TestIntegration_HungInstanceDoesNotBlockOthers(t *testing.T) {
	a := startTarantool(t)
	b := startTarantool(t)
	setRO(t, b, true)

	// Role changes are seen only by periodic checks, as in the v3 pool.
	p, err := New(Opts[zone]{
		Detector:      pollOnly{},
		CheckInterval: 100 * time.Millisecond,
		CheckTimeout:  300 * time.Millisecond,
		Reconnect:     ExponentialBackoff{Min: 50 * time.Millisecond, Max: 200 * time.Millisecond},
	}, instanceOf("a", a), instanceOf("b", b))
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))

	frozen := freeze(t, a, 3*time.Second)
	frozenAt := time.Now()

	// The hung instance is detected by the check timeout.
	assert.Eventually(t, func() bool {
		st, _ := p.Instance("a")
		return st.Health == HealthDown
	}, 2*time.Second, 20*time.Millisecond, "a must be down by the check timeout")

	// Another instance is served as usual while a is frozen.
	setRO(t, b, false)
	assert.Eventually(t, func() bool {
		st, _ := p.Instance("b")
		return st.Role == RoleMaster
	}, time.Second, 20*time.Millisecond, "the role change of b is not seen")
	assert.Equal(t, b.addr, listenOf(t, p.Do(evalListen(), ModeRW)))
	assert.Less(t, time.Since(frozenAt), 3*time.Second, "checked while a is frozen")

	start := time.Now()
	_ = p.Summary()
	assert.Less(t, time.Since(start), 50*time.Millisecond)

	// The instance comes back after the freeze.
	_, err = frozen.Get()
	require.NoError(t, err)
	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))
}

// TestIntegration_RestartedInstanceReturns checks a crash of the master:
// write requests fail at once while it is down, and the restarted instance
// is back soon even after a long outage that grows the pause between
// connection attempts.
func TestIntegration_RestartedInstanceReturns(t *testing.T) {
	a := startTarantool(t)
	b := startTarantool(t)
	setRO(t, b, true)

	p, err := New(Opts[zone]{}, instanceOf("a", a), instanceOf("b", b))
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))

	require.NoError(t, a.inst.Stop())
	require.Eventually(t, func() bool {
		st, _ := p.Instance("a")
		return st.Health == HealthDown
	}, 2*time.Second, 10*time.Millisecond, "a must be down after the crash")

	// Write requests fail without waiting, read requests are served.
	start := time.Now()
	_, err = p.Do(evalListen(), ModeRW).Get()
	require.ErrorIs(t, err, ErrNoInstance)
	assert.Less(t, time.Since(start), 100*time.Millisecond)
	assert.Equal(t, b.addr, listenOf(t, p.Do(evalListen(), ModeRO)))

	// The pause between connection attempts grows during the outage. With
	// a limit of 10 seconds the instance returned about 3 seconds after
	// the restart here.
	time.Sleep(3 * time.Second)
	require.NoError(t, test_helpers.RestartTarantool(a.inst))
	restarted := time.Now()
	require.NoError(t, p.WaitInstance(waitCtx(t), "a"))
	assert.Less(t, time.Since(restarted), 2*time.Second,
		"the restarted instance must be back within the default backoff limit")
	assert.Equal(t, a.addr, listenOf(t, p.Do(evalListen(), ModeRW)))
}

// BenchmarkIntegration_Ping compares the round trip through this pool and the
// go-tarantool v3 pool on a single instance.
func BenchmarkIntegration_Ping(b *testing.B) {
	if _, err := exec.LookPath("tarantool"); err != nil {
		b.Skip("tarantool is not found")
	}
	script, err := filepath.Abs(filepath.Join("testdata", "config.lua"))
	if err != nil {
		b.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	dialer := tarantool.NetDialer{Address: addr, User: "test", Password: "test"}
	inst, err := test_helpers.StartTarantool(test_helpers.StartOpts{
		Listen: addr, Dialer: dialer, InitScript: script,
		WaitStart: 100 * time.Millisecond, ConnectRetry: 20, RetryTimeout: 250 * time.Millisecond,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer test_helpers.StopTarantoolWithCleanup(inst)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	xp, err := New(Opts[zone]{}, Instance[zone]{Name: "a", Dialer: dialer})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = xp.Close() }()
	if err := xp.WaitReady(ctx, ModeRW); err != nil {
		b.Fatal(err)
	}

	v3, err := v3pool.New(ctx, []v3pool.Instance{{Name: "a", Dialer: dialer}})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = v3.Close() }()

	run := func(b *testing.B, do func(tarantool.Request) tarantool.Future) {
		b.Helper()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			req := tarantool.NewPingRequest()
			for pb.Next() {
				if _, err := do(req).Get(); err != nil {
					b.Error(err)
					return
				}
			}
		})
	}
	b.Run("x_pool", func(b *testing.B) {
		run(b, func(r tarantool.Request) tarantool.Future { return xp.Do(r, ModeRW) })
	})
	b.Run("v3_pool", func(b *testing.B) {
		run(b, func(r tarantool.Request) tarantool.Future { return v3.Do(r, v3pool.ModeRW) })
	})
}

// Remove and Shutdown close connections gracefully even if the endpoint was
// idle before them, so a request in flight completes.
func TestIntegration_GracefulRemoveAndShutdown(t *testing.T) {
	slow := func() tarantool.Request {
		return tarantool.NewEvalRequest("require('fiber').sleep(0.3) return 'done'")
	}

	t.Run("remove", func(t *testing.T) {
		a := startTarantool(t)
		p, err := New(Opts[zone]{}, instanceOf("a", a))
		require.NoError(t, err)
		defer func() { _ = p.Close() }()
		require.NoError(t, p.WaitReady(waitCtx(t), ModeRW))

		fut := p.Do(slow(), ModeRW)
		require.Eventually(t, func() bool {
			st, _ := p.Instance("a")
			return st.InFlight > 0
		}, time.Second, 5*time.Millisecond)

		require.NoError(t, p.Remove(waitCtx(t), "a"))
		res, err := fut.Get()
		require.NoError(t, err)
		assert.Equal(t, []any{"done"}, res)
	})

	t.Run("shutdown", func(t *testing.T) {
		a := startTarantool(t)
		p, err := New(Opts[zone]{}, instanceOf("a", a))
		require.NoError(t, err)
		require.NoError(t, p.WaitReady(waitCtx(t), ModeRW))

		fut := p.Do(slow(), ModeRW)
		require.Eventually(t, func() bool {
			st, _ := p.Instance("a")
			return st.InFlight > 0
		}, time.Second, 5*time.Millisecond)

		require.NoError(t, p.Shutdown(waitCtx(t)))
		res, err := fut.Get()
		require.NoError(t, err)
		assert.Equal(t, []any{"done"}, res)
	})
}

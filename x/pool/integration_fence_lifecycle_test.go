//go:build unix

package pool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/test_helpers"
)

// These tests need the tarantool binary and are skipped without it. They use
// SIGSTOP to hang an instance, so they are built on Unix only.

// ilPassiveMsg is the error of an instance of a passive cluster.
const ilPassiveMsg = "DML is blocked, cluster is passive"

// ilPassiveFile is the name of the file in the work directory of an instance
// that makes it passive. test_helpers.RestartTarantool removes only the
// snapshots and the WAL of the work directory, so the file survives a
// restart, while a space would not.
const ilPassiveFile = "il_passive"

// ilInitScript defines the functions of the tests before it runs the shared
// config.lua, so they exist before the instance listens: the pool may
// connect and probe it at once.
const ilInitScript = `
local fio = require('fio')
local fiber = require('fiber')

local passive_file = fio.pathjoin(os.getenv('TEST_TNT_WORK_DIR'), %q)
local passive_msg = %q

local function check_passive()
    assert(not fio.path.exists(passive_file), passive_msg)
end

-- il_calls counts the calls of the application, rejected ones included.
il_calls = 0

function il_call()
    il_calls = il_calls + 1
    check_passive()
    return box.cfg.listen
end

function il_probe()
    check_passive()
    return true
end

-- il_slow blocks until il_release is called, then works as il_call.
il_waiting = 0
local released = false
local gate = fiber.cond()

function il_slow()
    il_waiting = il_waiting + 1
    while not released do
        gate:wait()
    end
    return il_call()
end

function il_release()
    released = true
    gate:broadcast()
end

dofile(%q)
`

// ilStart starts an instance with the functions of ilInitScript.
func ilStart(t *testing.T) *tntInstance {
	t.Helper()
	skipWithoutWatchers(t)

	config, err := filepath.Abs(filepath.Join("testdata", "config.lua"))
	require.NoError(t, err)
	script := filepath.Join(t.TempDir(), "il_init.lua")
	require.NoError(t, os.WriteFile(script,
		fmt.Appendf(nil, ilInitScript, ilPassiveFile, ilPassiveMsg, config), 0o600))

	addr := freeAddr(t)
	dialer := tarantool.NetDialer{Address: addr, User: "test", Password: "test"}
	inst, err := test_helpers.StartTarantool(test_helpers.StartOpts{
		Listen:       addr,
		Dialer:       dialer,
		InitScript:   script,
		WorkDir:      t.TempDir(),
		WaitStart:    100 * time.Millisecond,
		ConnectRetry: 20,
		RetryTimeout: 250 * time.Millisecond,
	})
	require.NoError(t, err)

	ti := &tntInstance{addr: addr, dialer: dialer, inst: inst}
	t.Cleanup(func() { test_helpers.StopTarantoolWithCleanup(ti.inst) })
	return ti
}

// ilSetPassive makes the instance reject calls, or serve them again. The
// state survives a restart.
func ilSetPassive(t *testing.T, ti *tntInstance, passive bool) {
	t.Helper()
	path := filepath.Join(ti.inst.Opts.WorkDir, ilPassiveFile)
	if passive {
		require.NoError(t, os.WriteFile(path, nil, 0o600))
		return
	}
	require.NoError(t, os.Remove(path))
}

// ilIsPassive recognizes the error of a passive instance.
func ilIsPassive(err error) bool {
	var se tarantool.ServerError
	return errors.As(err, &se) && strings.Contains(se.Msg, "cluster is passive")
}

// ilProbe checks whether the instance serves calls.
func ilProbe(ctx context.Context, conn *tarantool.Connection) error {
	_, err := conn.Do(tarantool.NewCallRequest("il_probe").Context(ctx)).Get()
	return err
}

// ilFence fences an instance for d, the same pause for every fencing, and
// probes it at connect and when a fence expires.
func ilFence(d time.Duration) FenceOpts {
	return FenceOpts{
		IsFenced: ilIsPassive,
		Backoff:  ExponentialBackoff{Min: d, Max: d},
		Probe:    ilProbe,
	}
}

// ilCall sends a call through the pool and returns the listen address of the
// instance that served it.
func ilCall(t *testing.T, p *Pool[zone]) string {
	t.Helper()
	var res []string
	require.NoError(t, p.Do(tarantool.NewCallRequest("il_call"), ModeAny).GetTyped(&res))
	require.Len(t, res, 1)
	return res[0]
}

// ilEval evaluates the expression on the instance through a connection of
// its own, bypassing the pool.
func ilEval(t *testing.T, ti *tntInstance, expr string) any {
	t.Helper()
	conn, err := tarantool.Connect(waitCtx(t), ti.dialer, tarantool.Opts{Timeout: 5 * time.Second})
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	return ilEvalOn(t, conn, expr)
}

func ilEvalOn(t *testing.T, conn *tarantool.Connection, expr string) any {
	t.Helper()
	res, err := conn.Do(tarantool.NewEvalRequest("return " + expr)).Get()
	require.NoError(t, err)
	require.Len(t, res, 1)
	return res[0]
}

// ilEvalInt evaluates an integer expression on the instance.
func ilEvalInt(t *testing.T, ti *tntInstance, expr string) uint64 {
	t.Helper()
	n, err := test_helpers.ConvertUint64(ilEval(t, ti, expr))
	require.NoError(t, err)
	return n
}

// ilEvents keeps the events of the pool.
type ilEvents struct {
	mu     sync.Mutex
	events []Event[zone]
}

func (l *ilEvents) add(ev Event[zone]) {
	l.mu.Lock()
	l.events = append(l.events, ev)
	l.mu.Unlock()
}

// of returns the events of the kind of the instance.
func (l *ilEvents) of(name string, kind EventKind) []Event[zone] {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []Event[zone]
	for _, ev := range l.events {
		if ev.Name == name && ev.Kind == kind {
			out = append(out, ev)
		}
	}
	return out
}

func (l *ilEvents) len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.events)
}

// TestIntegrationFenceLifecycle_RestartRefencesPassiveInstance checks that a
// fence lasts while the connection does: a restart clears the fence of the
// instance, and the probe at connect fences it again from the start while it
// is still passive, so not a single request reaches the restarted process.
// An instance that is active after a restart is not fenced, even if its old
// fence had a long time to go.
func TestIntegrationFenceLifecycle_RestartRefencesPassiveInstance(t *testing.T) {
	a := ilStart(t)
	b := ilStart(t)
	ilSetPassive(t, a, true)

	// The fence never expires by itself: only a new connection ends it.
	p, err := New(Opts[zone]{
		CheckInterval: 100 * time.Millisecond,
		Reconnect:     ExponentialBackoff{Min: 20 * time.Millisecond, Max: 100 * time.Millisecond},
		Fence:         ilFence(time.Hour),
	})
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	events := &ilEvents{}
	defer p.Subscribe(events.add)()
	require.NoError(t, p.Add(instanceOf("a", a)))
	require.NoError(t, p.Add(instanceOf("b", b)))
	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))

	// onlyB checks that the calls bypass a and that none of them has reached
	// the current process of a.
	onlyB := func() {
		t.Helper()
		for range 10 {
			assert.Equal(t, b.addr, ilCall(t, p))
		}
		assert.Equal(t, uint64(0), ilEvalInt(t, a, "il_calls"), "a call has reached a")
	}
	// readyAt waits for the n-th EventReady of a and returns it.
	readyAt := func(n int) Event[zone] {
		t.Helper()
		require.Eventually(t, func() bool { return len(events.of("a", EventReady)) >= n },
			5*time.Second, 10*time.Millisecond)
		evs := events.of("a", EventReady)
		require.Len(t, evs, n)
		return evs[n-1]
	}
	// restart restarts a and waits until it is ready with a new connection.
	restart := func(n int) Event[zone] {
		t.Helper()
		require.NoError(t, a.inst.Stop())
		require.Eventually(t, func() bool { return len(events.of("a", EventDown)) >= n },
			5*time.Second, 10*time.Millisecond)
		down := events.of("a", EventDown)[n-1]
		assert.True(t, down.Old.Fenced, "a is fenced before the restart")
		assert.False(t, down.New.Fenced, "the fence is cleared with the connection")
		st, _ := p.Instance("a")
		assert.False(t, st.Fenced)
		assert.True(t, st.FencedUntil.IsZero())

		require.NoError(t, test_helpers.RestartTarantool(a.inst))
		return readyAt(n + 1)
	}

	// The first connection is fenced from the start.
	ev := readyAt(1)
	assert.True(t, ev.New.Fenced, "a is ready and fenced at once")
	assert.True(t, ilIsPassive(ev.New.Err), ev.New.Err)
	onlyB()

	// After a restart the instance is still passive: it is fenced again
	// from the start, without a request.
	ev = restart(1)
	assert.True(t, ev.New.Fenced, "the restarted instance is fenced at once")
	assert.WithinDuration(t, time.Now().Add(time.Hour), ev.New.FencedUntil, time.Minute)
	onlyB()

	// The instance serves calls again, but its fence goes on: nothing checks
	// it before the fence expires in an hour.
	ilSetPassive(t, a, false)
	require.NoError(t, p.Refresh("a"))
	onlyB()
	st, _ := p.Instance("a")
	assert.True(t, st.Fenced)

	// A restart drops the fence, and the probe at connect lets requests in.
	ev = restart(2)
	assert.False(t, ev.New.Fenced, "the restarted active instance is not fenced")
	require.Eventually(t, func() bool { return ilCall(t, p) == a.addr },
		5*time.Second, 10*time.Millisecond, "calls do not reach a")
	assert.Positive(t, ilEvalInt(t, a, "il_calls"))

	assert.Empty(t, events.of("a", EventUnfenced), "the fence ends only with a connection")
	assert.Empty(t, events.of("b", EventFenced))
}

// TestIntegrationFenceLifecycle_HungProbeDoesNotBlockStop checks a probe of a
// fenced instance that hangs because the instance is stopped by SIGSTOP:
// Close, Remove and Deactivate wait for the probe but return within the
// check timeout and a margin, and the other instance serves requests while
// the probe hangs.
func TestIntegrationFenceLifecycle_HungProbeDoesNotBlockStop(t *testing.T) {
	const checkTimeout = 3 * time.Second
	const margin = time.Second

	for _, tc := range []struct {
		name string
		stop func(ctx context.Context, p *Pool[zone]) error
		// waits reports whether the call returns after the monitor of a.
		// Deactivate waits only until the instances are parked: their
		// monitors are stopped, and the pool waits for them before it
		// connects again.
		waits bool
	}{
		{"close", func(_ context.Context, p *Pool[zone]) error { return p.Close() }, true},
		{"remove", func(ctx context.Context, p *Pool[zone]) error {
			return p.Remove(ctx, "a")
		}, true},
		{"deactivate", func(ctx context.Context, p *Pool[zone]) error {
			return p.Deactivate(ctx)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := ilStart(t)
			b := ilStart(t)
			ilSetPassive(t, a, true)
			// SIGKILL stops a stopped process too, but let it go on first.
			t.Cleanup(func() { _ = a.inst.Signal(syscall.SIGCONT) })

			// probing is the number of probes of a in progress, and
			// lastStart is when the last of them started.
			var probing atomic.Int32
			var lastStart atomic.Int64
			fence := ilFence(50 * time.Millisecond)
			fence.Probe = func(ctx context.Context, conn *tarantool.Connection) error {
				if conn.Addr().String() != a.addr {
					return ilProbe(ctx, conn)
				}
				probing.Add(1)
				lastStart.Store(time.Now().UnixNano())
				defer probing.Add(-1)
				return ilProbe(ctx, conn)
			}
			// A long check interval: only the probes check the instances,
			// so a is not reconnected while it hangs.
			p, err := New(Opts[zone]{
				CheckInterval: time.Hour,
				CheckTimeout:  checkTimeout,
				Fence:         fence,
			}, instanceOf("a", a), instanceOf("b", b))
			require.NoError(t, err)
			defer func() { _ = p.Close() }()
			require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))
			st, _ := p.Instance("a")
			require.True(t, st.Fenced)

			// Hang the instance and make sure it is stopped: a ping sent
			// after the signal is not answered.
			stoppedAt := time.Now().UnixNano()
			require.NoError(t, a.inst.Signal(syscall.SIGSTOP))
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			_, err = p.DoOn(tarantool.NewPingRequest().Context(ctx), "a").Get()
			cancel()
			require.Error(t, err, "a is not stopped")

			// A probe started after the signal hangs.
			require.Eventually(t, func() bool {
				return probing.Load() == 1 && lastStart.Load() > stoppedAt
			}, checkTimeout/2, time.Millisecond, "no hung probe")

			// The other instance serves requests meanwhile.
			for range 10 {
				assert.Equal(t, b.addr, ilCall(t, p))
			}
			require.Equal(t, int32(1), probing.Load(), "the probe is still hung")

			start := time.Now()
			require.NoError(t, tc.stop(waitCtx(t), p))
			elapsed := time.Since(start)
			assert.Less(t, elapsed, checkTimeout+margin)
			if tc.waits {
				assert.Equal(t, int32(0), probing.Load(), "the probe is not waited for")
			} else {
				assert.Eventually(t, func() bool { return probing.Load() == 0 },
					checkTimeout+margin-elapsed, time.Millisecond, "the probe is not stopped")
			}

			switch tc.name {
			case "remove":
				for range 10 {
					assert.Equal(t, b.addr, ilCall(t, p))
				}
				_, ok := p.Instance("a")
				assert.False(t, ok)
			case "deactivate":
				// The stopped probe does not bring a back.
				assert.Equal(t, 2, p.Summary().Parked)
				assert.Equal(t, 0, p.Summary().Fenced)
			}
		})
	}
}

// ilLogs is a slog.Handler that keeps the messages of records.
type ilLogs struct {
	mu   sync.Mutex
	msgs []string
}

func (l *ilLogs) Enabled(context.Context, slog.Level) bool { return true }

func (l *ilLogs) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	l.msgs = append(l.msgs, r.Message)
	l.mu.Unlock()
	return nil
}

func (l *ilLogs) WithAttrs([]slog.Attr) slog.Handler { return l }

func (l *ilLogs) WithGroup(string) slog.Handler { return l }

func (l *ilLogs) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.msgs...)
}

// The only request slot stays occupied until after Deactivate returns.
// Neither the role watcher nor its acknowledgements may need that slot.
func TestIntegration_DeactivateWithRateLimit(t *testing.T) {
	a := ilStart(t)
	inst := instanceOf("a", a)
	inst.Opts.RateLimit = 1
	inst.Opts.RLimitAction = tarantool.RLimitWait
	inst.Opts.Timeout = time.Hour
	p, err := New(Opts[zone]{CheckInterval: time.Hour}, inst)
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	require.NoError(t, p.WaitReady(waitCtx(t), ModeRW))

	fut := p.Do(tarantool.NewCallRequest("il_slow"), ModeRW)
	require.Eventually(t, func() bool { return ilEvalInt(t, a, "il_waiting") == 1 },
		5*time.Second, 10*time.Millisecond)
	// The endpoint must be able to register a new key while the call is pending.
	events := make(chan struct{}, 1)
	w, err := p.NewWatcher("rate-limit", func(tarantool.WatchEvent) { events <- struct{}{} }, ModeAny)
	require.NoError(t, err)
	select {
	case <-events:
	case <-time.After(5 * time.Second):
		t.Fatal("the pool watcher is waiting for a slot")
	}
	defer w.Unregister()

	// The second push needs an acknowledgement of the first one.
	setRO(t, a, true)
	require.NoError(t, p.WaitReady(waitCtx(t), ModeRO))
	setRO(t, a, false)
	require.NoError(t, p.WaitReady(waitCtx(t), ModeRW))
	require.NoError(t, p.Deactivate(waitCtx(t)))
	require.Equal(t, 1, p.Summary().Parked)
	select {
	case <-fut.WaitChan():
		t.Fatal("parking interrupted the in-flight call")
	default:
	}
	ilEval(t, a, "(il_release())")
	select {
	case <-fut.WaitChan():
		require.Equal(t, a.addr, listenOf(t, fut))
	case <-time.After(5 * time.Second):
		t.Fatal("the in-flight call did not complete")
	}
}

// TestIntegrationFenceLifecycle_GracefulShutdownWithFencing checks Shutdown
// of a pool with fencing while requests are in flight: the requests
// complete, and their results, rejections included, read after the
// shutdown do not change the state of the pool. No connection of the pool
// remains on the server side.
func TestIntegrationFenceLifecycle_GracefulShutdownWithFencing(t *testing.T) {
	a := ilStart(t)
	b := ilStart(t)

	p, err := New(Opts[zone]{Fence: ilFence(time.Hour)},
		instanceOf("a", a), instanceOf("b", b))
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))
	events := &ilEvents{}
	defer p.Subscribe(events.add)()

	// Connections that see the instances from the server side.
	admins := map[*tntInstance]*tarantool.Connection{}
	for _, ti := range []*tntInstance{a, b} {
		conn, err := tarantool.Connect(waitCtx(t), ti.dialer, tarantool.Opts{Timeout: 5 * time.Second})
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		admins[ti] = conn
	}
	// connections waits until the instances have n connections each.
	connections := func(n uint64) {
		t.Helper()
		for ti, conn := range admins {
			assert.Eventually(t, func() bool {
				cur, err := test_helpers.ConvertUint64(
					ilEvalOn(t, conn, "box.stat.net().CONNECTIONS.current"))
				require.NoError(t, err)
				return cur == n
			}, 5*time.Second, 10*time.Millisecond, "connections of %s", ti.addr)
		}
	}
	// The pool and the admin.
	connections(2)

	const perInstance = 3
	futs := make([]tarantool.Future, 0, 2*perInstance)
	for range 2 * perInstance {
		futs = append(futs, p.Do(tarantool.NewCallRequest("il_slow"), ModeAny))
	}
	for _, conn := range admins {
		require.Eventually(t, func() bool {
			n, err := test_helpers.ConvertUint64(ilEvalOn(t, conn, "il_waiting"))
			require.NoError(t, err)
			return n == perInstance
		}, 5*time.Second, 10*time.Millisecond, "the calls are not in flight")
	}
	// The calls to a are rejected when they are released.
	ilSetPassive(t, a, true)

	shutdown := make(chan error, 1)
	go func() { shutdown <- p.Shutdown(waitCtx(t)) }()
	require.Eventually(t, func() bool {
		_, err := p.Do(tarantool.NewPingRequest(), ModeAny).Get()
		return errors.Is(err, ErrClosed)
	}, 5*time.Second, time.Millisecond)
	select {
	case err := <-shutdown:
		require.FailNow(t, "Shutdown has not waited for the requests", "%v", err)
	default:
	}
	for _, conn := range admins {
		ilEvalOn(t, conn, "(il_release())")
	}
	select {
	case err := <-shutdown:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "Shutdown has not returned")
	}
	connections(1)

	stA, _ := p.Instance("a")
	stB, _ := p.Instance("b")
	sum := p.Summary()
	nEvents := events.len()

	served := map[string]int{}
	for _, fut := range futs {
		var res []string
		err := fut.GetTyped(&res)
		if err != nil {
			require.True(t, ilIsPassive(err), err)
			served["rejected"]++
			continue
		}
		require.Len(t, res, 1)
		served[res[0]]++
	}
	assert.Equal(t, map[string]int{"rejected": perInstance, b.addr: perInstance}, served)

	// The results read after the shutdown change nothing.
	afterA, _ := p.Instance("a")
	afterB, _ := p.Instance("b")
	assert.Equal(t, stA, afterA)
	assert.Equal(t, stB, afterB)
	assert.False(t, afterA.Fenced)
	assert.Equal(t, sum, p.Summary())
	assert.Equal(t, nEvents, events.len())
	_, err = p.Do(tarantool.NewCallRequest("il_call"), ModeAny).Get()
	require.ErrorIs(t, err, ErrClosed)
}

// TestIntegrationFenceLifecycle_NoFenceLogAfterShutdown checks that a
// rejection read after Shutdown from a request that was in flight does not
// log a fencing: the connection is closed, and the instance is not fenced.
func TestIntegrationFenceLifecycle_NoFenceLogAfterShutdown(t *testing.T) {
	a := ilStart(t)

	logs := &ilLogs{}
	p, err := New(Opts[zone]{
		Fence:  ilFence(time.Hour),
		Logger: slog.New(logs),
	}, instanceOf("a", a))
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	require.NoError(t, p.WaitInstance(waitCtx(t), "a"))

	fut := p.Do(tarantool.NewCallRequest("il_slow"), ModeAny)
	require.Eventually(t, func() bool { return ilEvalInt(t, a, "il_waiting") == 1 },
		5*time.Second, 10*time.Millisecond, "the call is not in flight")
	ilSetPassive(t, a, true)

	shutdown := make(chan error, 1)
	go func() { shutdown <- p.Shutdown(waitCtx(t)) }()
	require.Eventually(t, func() bool {
		_, err := p.Do(tarantool.NewPingRequest(), ModeAny).Get()
		return errors.Is(err, ErrClosed)
	}, 5*time.Second, time.Millisecond)
	ilEval(t, a, "(il_release())")
	require.NoError(t, <-shutdown)

	before := logs.all()
	_, err = fut.Get()
	require.True(t, ilIsPassive(err), err)
	assert.Equal(t, before, logs.all(), "logs after the shutdown")
}

const ilFailKey = "il.fail"

var errIlMonitorFailed = errors.New("the monitor is asked to fail")

// ilFailingMonitor makes the instance ready with the role of
// BoxStatusDetector and fails when the instance broadcasts a value of
// ilFailKey that differs from the one at the start of Run, so a new
// connection does not fail again.
type ilFailingMonitor struct{}

func (ilFailingMonitor) Run(ctx context.Context, v MonitorView) error {
	values := make(chan any, 16)
	w, err := v.Conn().NewWatcher(ilFailKey, func(ev tarantool.WatchEvent) {
		select {
		case values <- ev.Value:
		default:
		}
	})
	if err != nil {
		return err
	}
	defer w.Unregister()

	role, err := BoxStatusDetector{}.Detect(ctx, v.Conn())
	if err != nil {
		return err
	}
	var initial any
	select {
	case initial = <-values:
	case <-ctx.Done():
		return nil
	}
	v.Set(Status{Role: role})

	for {
		select {
		case <-ctx.Done():
			return nil
		case value := <-values:
			if value != initial {
				return fmt.Errorf("%w: %v", errIlMonitorFailed, value)
			}
		}
	}
}

// TestIntegrationFenceLifecycle_MonitorErrorReconnects checks a custom monitor
// that fails on a real instance: the pool makes the instance down with the
// error of the monitor, reconnects, and the instance is ready again with a
// new session on the server.
func TestIntegrationFenceLifecycle_MonitorErrorReconnects(t *testing.T) {
	a := ilStart(t)

	p, err := New(Opts[zone]{
		Monitor:   ilFailingMonitor{},
		Reconnect: ExponentialBackoff{Min: 20 * time.Millisecond, Max: 100 * time.Millisecond},
	})
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	events := &ilEvents{}
	defer p.Subscribe(events.add)()
	require.NoError(t, p.Add(instanceOf("a", a)))
	require.NoError(t, p.WaitInstance(waitCtx(t), "a"))

	session := func() uint64 {
		t.Helper()
		res, err := p.DoOn(tarantool.NewEvalRequest("return box.session.id()"), "a").Get()
		require.NoError(t, err)
		require.Len(t, res, 1)
		id, err := test_helpers.ConvertUint64(res[0])
		require.NoError(t, err)
		return id
	}
	before, _ := p.Instance("a")
	oldSession := session()

	ilEval(t, a, "(box.broadcast('"+ilFailKey+"', 1))")

	require.Eventually(t, func() bool { return len(events.of("a", EventDown)) == 1 },
		5*time.Second, 10*time.Millisecond, "a is not down")
	require.ErrorIs(t, events.of("a", EventDown)[0].New.Err, errIlMonitorFailed)
	require.Eventually(t, func() bool { return len(events.of("a", EventReady)) == 2 },
		5*time.Second, 10*time.Millisecond, "a is not ready again")
	require.NoError(t, p.WaitInstance(waitCtx(t), "a"))

	st, _ := p.Instance("a")
	assert.Greater(t, st.Attempts, before.Attempts)
	assert.Equal(t, RoleMaster, st.Role)
	assert.NotEqual(t, oldSession, session(), "the server sees a new session")
	assert.Len(t, events.of("a", EventDown), 1, "the new connection does not fail")

	// The old session is closed on the server side.
	assert.Eventually(t, func() bool {
		closed, ok := ilEval(t, a,
			fmt.Sprintf("box.session.exists(%d) == false", oldSession)).(bool)
		return ok && closed
	}, 5*time.Second, 10*time.Millisecond)
}

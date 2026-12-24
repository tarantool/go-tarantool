package pool

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
)

// These tests fence real Tarantool instances. They are skipped without the
// tarantool binary.

// ifPassiveMsg is the error of an instance of a passive cluster.
const ifPassiveMsg = "DML is blocked, cluster is passive"

// ifStatusKey is the key an instance broadcasts the state of its cluster
// by.
const ifStatusKey = "cluster.status"

var ifErrPassive = errors.New("the cluster is passive")

// ifIsPassive recognizes the error of an instance that does not serve
// requests now.
func ifIsPassive(err error) bool {
	var se tarantool.ServerError
	return errors.As(err, &se) && strings.Contains(se.Msg, "cluster is passive")
}

// ifSetupLua defines the functions of the application on an instance:
// if_read returns the listen address of the instance and if_probe checks
// it. Both fail with the error of a passive cluster while if_state.passive
// is set, and count their calls.
const ifSetupLua = `
local msg = ...
rawset(_G, 'if_state', {passive = false, calls = 0, probes = 0})
rawset(_G, 'if_read', function()
    if_state.calls = if_state.calls + 1
    assert(not if_state.passive, msg)
    return box.cfg.listen
end)
rawset(_G, 'if_probe', function()
    if_state.probes = if_state.probes + 1
    assert(not if_state.passive, msg)
end)
`

// ifAdmin connects to the instance bypassing the pool.
func ifAdmin(t *testing.T, ti *tntInstance) *tarantool.Connection {
	t.Helper()
	conn, err := tarantool.Connect(waitCtx(t), ti.dialer,
		tarantool.Opts{Timeout: 5 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// ifEval evaluates the expression through the connection.
func ifEval(t *testing.T, conn *tarantool.Connection, expr string, args ...any) []any {
	t.Helper()
	if args == nil {
		args = []any{}
	}
	res, err := conn.Do(tarantool.NewEvalRequest(expr).Args(args)).Get()
	require.NoError(t, err)
	return res
}

// ifSetup defines the functions of the application on the instance and
// returns a connection to it that bypasses the pool.
func ifSetup(t *testing.T, ti *tntInstance) *tarantool.Connection {
	t.Helper()
	conn := ifAdmin(t, ti)
	ifEval(t, conn, ifSetupLua, ifPassiveMsg)
	return conn
}

// ifSetPassive makes the instance reject or serve the calls of the
// application.
func ifSetPassive(t *testing.T, admin *tarantool.Connection, passive bool) {
	t.Helper()
	ifEval(t, admin, "if_state.passive = ...", passive)
}

// ifCounters returns the numbers of calls of if_read and if_probe on the
// instance.
func ifCounters(t *testing.T, admin *tarantool.Connection) (calls, probes int) {
	t.Helper()
	calls, probes, err := ifCountersErr(admin)
	require.NoError(t, err)
	return calls, probes
}

// ifCountersErr is ifCounters for a condition of require.Eventually.
func ifCountersErr(admin *tarantool.Connection) (calls, probes int, err error) {
	var res []int
	err = admin.Do(tarantool.NewEvalRequest(
		"return if_state.calls, if_state.probes").Args([]any{})).GetTyped(&res)
	if err != nil {
		return 0, 0, err
	}
	if len(res) != 2 {
		return 0, 0, fmt.Errorf("unexpected result %v", res)
	}
	return res[0], res[1], nil
}

// ifBroadcast publishes the state of the cluster on the instance.
func ifBroadcast(t *testing.T, admin *tarantool.Connection, status string) {
	t.Helper()
	ifEval(t, admin, "box.broadcast(...)", ifStatusKey, status)
}

// ifRead calls if_read on a replica through the pool and returns the listen
// address of the instance that served it, or the error.
func ifRead(p *Pool[zone]) (string, error) {
	var res []string
	err := p.Do(tarantool.NewCallRequest("if_read"), ModeRO).GetTyped(&res)
	if err != nil {
		return "", err
	}
	return res[0], nil
}

// ifReadResponse calls if_read on a replica through the pool and reads the
// result by GetResponse. It returns the listen address of the instance that
// served it, or the error decoded from the response.
func ifReadResponse(t *testing.T, p *Pool[zone]) (string, error) {
	t.Helper()
	resp, err := p.Do(tarantool.NewCallRequest("if_read"), ModeRO).GetResponse()
	require.NoError(t, err, "a server error is returned inside the response")
	require.NotNil(t, resp)
	data, err := resp.Decode()
	if err != nil {
		assert.NotEqual(t, tarantool.ErrorNo, resp.Header().Error)
		return "", err
	}
	require.Len(t, data, 1)
	addr, ok := data[0].(string)
	require.True(t, ok, data)
	return addr, nil
}

// ifConnA returns the connection of the pool to the ready instance a.
func ifConnA(p *Pool[zone]) *tarantool.Connection {
	v := p.view.Load()
	i, ok := v.lay.index["a"]
	if !ok {
		return nil
	}
	return v.conns[i]
}

// ifSessionA returns the id and the socket descriptor of the session of
// the pool connection on the instance a.
func ifSessionA(t *testing.T, p *Pool[zone]) (id, fd uint64) {
	t.Helper()
	var res []uint64
	const expr = "local sid = box.session.id(); return sid, box.session.fd(sid)"
	require.NoError(t, p.DoOn(tarantool.NewEvalRequest(expr).Args([]any{}), "a").GetTyped(&res))
	require.Len(t, res, 2)
	return res[0], res[1]
}

// ifStateA returns the state of the instance a.
func ifStateA(t *testing.T, p *Pool[zone]) InstanceState[zone] {
	t.Helper()
	st, ok := p.Instance("a")
	require.True(t, ok)
	return st
}

// ifFencedA reports whether the instance a is fenced.
func ifFencedA(p *Pool[zone]) bool {
	st, _ := p.Instance("a")
	return st.Fenced
}

// ifEvents records the events of the instance a.
type ifEvents struct {
	mu  sync.Mutex
	evs []Event[zone]
}

func ifRecord(t *testing.T, p *Pool[zone]) *ifEvents {
	t.Helper()
	r := &ifEvents{}
	cancel := p.Subscribe(func(ev Event[zone]) {
		if ev.Name != "a" {
			return
		}
		r.mu.Lock()
		r.evs = append(r.evs, ev)
		r.mu.Unlock()
	})
	t.Cleanup(cancel)
	return r
}

// count returns the number of events of the kind.
func (r *ifEvents) count(kind EventKind) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, ev := range r.evs {
		if ev.Kind == kind {
			n++
		}
	}
	return n
}

// last returns the last event of the kind.
func (r *ifEvents) last(kind EventKind) (Event[zone], bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, ev := range slices.Backward(r.evs) {
		if ev.Kind == kind {
			return ev, true
		}
	}
	return Event[zone]{}, false
}

// ifStartReplicas starts two read-only instances with the functions of the
// application and returns a connection to a that bypasses the pool.
func ifStartReplicas(t *testing.T) (a, b *tntInstance, adminA *tarantool.Connection) {
	t.Helper()
	a = startTarantool(t)
	b = startTarantool(t)
	setRO(t, a, true)
	setRO(t, b, true)
	adminA = ifSetup(t, a)
	ifSetup(t, b)
	return a, b, adminA
}

// ifServedBoth sends reads until both replicas serve one.
func ifServedBoth(t *testing.T, read func() (string, error), a, b *tntInstance) {
	t.Helper()
	seen := map[string]bool{}
	for range 4 {
		addr, err := read()
		require.NoError(t, err)
		seen[addr] = true
	}
	assert.Equal(t, map[string]bool{a.addr: true, b.addr: true}, seen)
}

// A replica that rejects requests with the error of a passive cluster is
// fenced by the first failed request and keeps its connection. Reads go to
// the other replica, the probe extends the fence while the instance rejects
// requests and ends it once the instance serves them again.
func TestIntegrationFence_RealError(t *testing.T) {
	a, b, adminA := ifStartReplicas(t)

	p, err := New(Opts[zone]{
		Fence: FenceOpts{
			IsFenced: ifIsPassive,
			Backoff:  ExponentialBackoff{Min: 50 * time.Millisecond, Max: 100 * time.Millisecond},
			Probe: func(ctx context.Context, conn *tarantool.Connection) error {
				_, err := conn.Do(tarantool.NewCallRequest("if_probe").Context(ctx)).Get()
				return err
			},
		},
	}, instanceOf("a", a), instanceOf("b", b))
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))
	events := ifRecord(t, p)

	conn := ifConnA(p)
	require.NotNil(t, conn)
	session, _ := ifSessionA(t, p)
	before := ifStateA(t, p)
	ifServedBoth(t, func() (string, error) { return ifRead(p) }, a, b)

	ifSetPassive(t, adminA, true)
	// Round robin reaches a in two reads: one of them fails and fences it.
	failed := 0
	for range 2 {
		if _, err := ifRead(p); err != nil {
			require.True(t, ifIsPassive(err), err)
			failed++
		}
	}
	require.Equal(t, 1, failed)

	// The instance is fenced when the result of the failed request is read.
	st := ifStateA(t, p)
	require.True(t, st.Fenced)
	assert.Equal(t, HealthReady, st.Health)
	assert.True(t, ifIsPassive(st.Err), st.Err)
	assert.False(t, st.FencedUntil.IsZero())
	assert.Equal(t, 1, p.Summary().Fenced)

	calls, probed := ifCounters(t, adminA)
	for range 10 {
		addr, err := ifRead(p)
		require.NoError(t, err)
		assert.Equal(t, b.addr, addr)
	}

	// The probe extends the fence while the instance rejects requests.
	require.Eventually(t, func() bool {
		_, n, err := ifCountersErr(adminA)
		return err == nil && n >= probed+3
	}, 5*time.Second, 10*time.Millisecond)
	st = ifStateA(t, p)
	assert.True(t, st.Fenced, "the probe extends the fence")
	assert.Equal(t, 0, events.count(EventUnfenced))
	got, _ := ifCounters(t, adminA)
	assert.Equal(t, calls, got, "no read reaches the fenced instance")

	// The fence ends once the probe succeeds.
	ifSetPassive(t, adminA, false)
	require.Eventually(t, func() bool { return !ifFencedA(p) },
		5*time.Second, 10*time.Millisecond)
	ifServedBoth(t, func() (string, error) { return ifRead(p) }, a, b)

	// The connection is the same all the time.
	st = ifStateA(t, p)
	assert.Equal(t, HealthReady, st.Health)
	require.NoError(t, st.Err)
	assert.Equal(t, before.Attempts, st.Attempts, "no new connection attempts")
	assert.Equal(t, before.ConnectedAt, st.ConnectedAt)
	assert.Same(t, conn, ifConnA(p))
	sessionNow, _ := ifSessionA(t, p)
	assert.Equal(t, session, sessionNow, "the session on the server is the same")
	// Events are delivered in order: the unfencing comes last.
	require.Eventually(t, func() bool { return events.count(EventUnfenced) == 1 },
		5*time.Second, 10*time.Millisecond)
	assert.Equal(t, 1, events.count(EventFenced))
	assert.Equal(t, 0, events.count(EventDown))
}

// A fence by a real error works for a result read by GetResponse: the error
// of Tarantool is decoded from the response body. Without a probe the fence
// expires by itself, the next read of the instance fences it again while it
// rejects requests, and reads reach both replicas once it serves them.
func TestIntegrationFence_GetResponse(t *testing.T) {
	a, b, adminA := ifStartReplicas(t)

	p, err := New(Opts[zone]{
		Fence: FenceOpts{
			IsFenced: ifIsPassive,
			Backoff:  ExponentialBackoff{Min: 500 * time.Millisecond, Max: 500 * time.Millisecond},
		},
	}, instanceOf("a", a), instanceOf("b", b))
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))
	events := ifRecord(t, p)
	read := func() (string, error) { return ifReadResponse(t, p) }

	conn := ifConnA(p)
	require.NotNil(t, conn)
	session, _ := ifSessionA(t, p)
	before := ifStateA(t, p)
	ifSetPassive(t, adminA, true)

	// fenceByRead sends two reads: round robin sends one of them to a, it
	// fails and fences the instance.
	fenceByRead := func() {
		t.Helper()
		failed := 0
		for range 2 {
			addr, err := read()
			if err != nil {
				require.True(t, ifIsPassive(err), err)
				failed++
				continue
			}
			assert.Equal(t, b.addr, addr)
		}
		require.Equal(t, 1, failed)
	}

	fenceByRead()
	st := ifStateA(t, p)
	require.True(t, st.Fenced, "the error in the response fences the instance")
	assert.True(t, ifIsPassive(st.Err), st.Err)
	for range 5 {
		addr, err := read()
		require.NoError(t, err)
		assert.Equal(t, b.addr, addr)
	}

	// The fence expires, and the next read of a fences it again.
	require.Eventually(t, func() bool { return !ifFencedA(p) },
		5*time.Second, 10*time.Millisecond)
	fenceByRead()
	assert.True(t, ifFencedA(p))

	ifSetPassive(t, adminA, false)
	require.Eventually(t, func() bool { return !ifFencedA(p) },
		5*time.Second, 10*time.Millisecond)
	ifServedBoth(t, read, a, b)

	require.Eventually(t, func() bool { return events.count(EventUnfenced) == 2 },
		5*time.Second, 10*time.Millisecond)
	assert.Equal(t, 2, events.count(EventFenced))
	assert.Equal(t, 0, events.count(EventDown))
	st = ifStateA(t, p)
	assert.Equal(t, before.Attempts, st.Attempts, "no new connection attempts")
	assert.Same(t, conn, ifConnA(p))
	sessionNow, _ := ifSessionA(t, p)
	assert.Equal(t, session, sessionNow, "the session on the server is the same")
}

// ifBroadcastMonitor fences an instance while it broadcasts that its
// cluster is passive. The role comes from the inner monitor. It waits for
// the current state of the cluster before the inner monitor makes the
// instance ready, so a passive instance is fenced from the start.
type ifBroadcastMonitor struct {
	inner Monitor
}

func (m ifBroadcastMonitor) Run(ctx context.Context, v MonitorView) error {
	bv := &ifBroadcastView{MonitorView: v}
	first := make(chan struct{})
	var once sync.Once
	w, err := v.Conn().NewWatcher(ifStatusKey, func(ev tarantool.WatchEvent) {
		bv.setPassive(ev.Value == "passive")
		once.Do(func() { close(first) })
	})
	if err != nil {
		return err
	}
	defer w.Unregister()

	select {
	case <-first:
	case <-ctx.Done():
		return nil
	}
	return m.inner.Run(ctx, bv)
}

// ifBroadcastView merges the statuses of the inner monitor with the
// broadcast state of the cluster.
type ifBroadcastView struct {
	MonitorView

	mu      sync.Mutex
	last    Status
	known   bool
	passive bool
}

func (v *ifBroadcastView) Set(s Status) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.last, v.known = s, true
	v.pushLocked()
}

func (v *ifBroadcastView) setPassive(passive bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.passive = passive
	v.last.Latency = 0
	if v.known {
		v.pushLocked()
	}
}

func (v *ifBroadcastView) pushLocked() {
	s := v.last
	if v.passive {
		s.Fenced = true
		s.Err = ifErrPassive
	}
	v.MonitorView.Set(s)
}

// ifBroadcastPool creates a pool of the instances with ifBroadcastMonitor.
func ifBroadcastPool(t *testing.T, opts Opts[zone], insts ...Instance[zone]) *Pool[zone] {
	t.Helper()
	opts.Monitor = ifBroadcastMonitor{inner: DetectorMonitor{}}
	opts.Reconnect = ExponentialBackoff{Min: 10 * time.Millisecond, Max: 50 * time.Millisecond}
	p, err := New(opts, insts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))
	return p
}

// A monitor fences a real instance by the state it publishes with
// box.broadcast: the instance stays connected while it is passive and
// returns to routing when it is active. When the connection breaks, the
// pool reconnects to the instance that is still passive, and it is fenced
// from the start.
func TestIntegrationFence_BroadcastMonitor(t *testing.T) {
	skipWithoutWatchers(t)
	a, b, adminA := ifStartReplicas(t)
	p := ifBroadcastPool(t, Opts[zone]{}, instanceOf("a", a), instanceOf("b", b))
	events := ifRecord(t, p)
	read := func() (string, error) { return ifRead(p) }

	conn := ifConnA(p)
	require.NotNil(t, conn)
	session, fd := ifSessionA(t, p)
	before := ifStateA(t, p)

	ifBroadcast(t, adminA, "passive")
	require.Eventually(t, func() bool { return ifFencedA(p) },
		5*time.Second, 10*time.Millisecond)
	calls, _ := ifCounters(t, adminA)
	for range 10 {
		addr, err := read()
		require.NoError(t, err)
		assert.Equal(t, b.addr, addr)
	}
	callsNow, _ := ifCounters(t, adminA)
	assert.Equal(t, calls, callsNow, "no read reaches the fenced instance")

	st := ifStateA(t, p)
	assert.Equal(t, HealthReady, st.Health)
	assert.Equal(t, RoleReplica, st.Role)
	require.ErrorIs(t, st.Err, ifErrPassive)
	assert.True(t, st.FencedUntil.IsZero(), "the monitor ends the fence, not a timer")

	ifBroadcast(t, adminA, "active")
	require.Eventually(t, func() bool { return !ifFencedA(p) },
		5*time.Second, 10*time.Millisecond)
	ifServedBoth(t, read, a, b)

	st = ifStateA(t, p)
	assert.Equal(t, before.Attempts, st.Attempts, "no new connection attempts")
	assert.Same(t, conn, ifConnA(p))
	sessionNow, _ := ifSessionA(t, p)
	assert.Equal(t, session, sessionNow, "the session on the server is the same")
	require.Eventually(t, func() bool { return events.count(EventUnfenced) == 1 },
		5*time.Second, 10*time.Millisecond)
	assert.Equal(t, 1, events.count(EventFenced))
	assert.Equal(t, 0, events.count(EventDown))

	// The instance is passive again, and the server breaks the connection
	// of the pool.
	ifBroadcast(t, adminA, "passive")
	require.Eventually(t, func() bool { return ifFencedA(p) },
		5*time.Second, 10*time.Millisecond)
	calls, _ = ifCounters(t, adminA)
	ifEval(t, adminA, "require('ffi').C.shutdown(..., 2)", fd)

	require.Eventually(t, func() bool {
		st, _ := p.Instance("a")
		return st.Health == HealthReady && st.Attempts > before.Attempts
	}, 5*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool { return events.count(EventDown) == 1 },
		5*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool { return events.count(EventReady) == 1 },
		5*time.Second, 10*time.Millisecond)
	ready, ok := events.last(EventReady)
	require.True(t, ok)
	assert.True(t, ready.New.Fenced, "the instance is fenced from the start")
	require.ErrorIs(t, ready.New.Err, ifErrPassive)

	assert.NotSame(t, conn, ifConnA(p))
	sessionNow, _ = ifSessionA(t, p)
	assert.NotEqual(t, session, sessionNow, "a new session on the server")
	st = ifStateA(t, p)
	assert.True(t, st.Fenced)
	for range 10 {
		addr, err := read()
		require.NoError(t, err)
		assert.Equal(t, b.addr, addr)
	}
	callsNow, _ = ifCounters(t, adminA)
	assert.Equal(t, calls, callsNow, "no read reaches the fenced instance")

	ifBroadcast(t, adminA, "active")
	require.Eventually(t, func() bool { return !ifFencedA(p) },
		5*time.Second, 10*time.Millisecond)
	ifServedBoth(t, read, a, b)
}

// A fenced master is still a master of the cluster: it counts for
// MultiMasterReject, so writes fail while another master appears, but it
// does not serve writes and HasMaster does not count it.
func TestIntegrationFence_FencedMaster(t *testing.T) {
	skipWithoutWatchers(t)
	a := startTarantool(t)
	b := startTarantool(t)
	setRO(t, b, true)
	adminA := ifAdmin(t, a)
	p := ifBroadcastPool(t, Opts[zone]{MultipleMasters: MultiMasterReject},
		instanceOf("a", a), instanceOf("b", b))
	hasMaster := func() bool { return HasMaster(p.Instances()) }

	assert.Equal(t, a.addr, listenOf(t, p.Do(evalListen(), ModeRW)))
	assert.True(t, hasMaster())

	ifBroadcast(t, adminA, "passive")
	require.Eventually(t, func() bool { return ifFencedA(p) },
		5*time.Second, 10*time.Millisecond)
	assert.False(t, hasMaster(), "a fenced master does not count")
	assert.False(t, p.IsReady(ModeRW))
	_, err := p.Do(evalListen(), ModeRW).Get()
	require.ErrorIs(t, err, ErrNoInstance)
	assert.Equal(t, b.addr, listenOf(t, p.Do(evalListen(), ModePreferRW)))
	sum := p.Summary()
	assert.Equal(t, []string{"a"}, sum.Masters)
	assert.Equal(t, 1, sum.Fenced)

	// b becomes a master too: the fenced master a still counts, so writes
	// are rejected.
	setRO(t, b, false)
	require.Eventually(t, func() bool {
		st, _ := p.Instance("b")
		return st.Role == RoleMaster
	}, 5*time.Second, 10*time.Millisecond)
	assert.True(t, hasMaster())
	assert.False(t, p.IsReady(ModeRW))
	_, err = p.Do(evalListen(), ModeRW).Get()
	require.ErrorIs(t, err, ErrMultipleMasters)
	_, err = p.Do(evalListen(), ModePreferRW).Get()
	require.ErrorIs(t, err, ErrMultipleMasters)
	assert.ElementsMatch(t, []string{"a", "b"}, p.Summary().Masters)

	// a steps down: the conflict is resolved while a is still fenced.
	setRO(t, a, true)
	require.NoError(t, p.WaitReady(waitCtx(t), ModeRW))
	assert.True(t, ifFencedA(p))
	assert.Equal(t, b.addr, listenOf(t, p.Do(evalListen(), ModeRW)))
	_, err = p.Do(evalListen(), ModeRO).Get()
	require.ErrorIs(t, err, ErrNoInstance, "the only replica is fenced")

	ifBroadcast(t, adminA, "active")
	require.Eventually(t, func() bool { return !ifFencedA(p) },
		5*time.Second, 10*time.Millisecond)
	assert.Equal(t, a.addr, listenOf(t, p.Do(evalListen(), ModeRO)))
	assert.Equal(t, b.addr, listenOf(t, p.Do(evalListen(), ModeRW)))
}

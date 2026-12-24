package pool

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

// msTimeout bounds every wait of the tests in this file.
const msTimeout = 5 * time.Second

var (
	msErrFence      = errors.New("fenced by the monitor")
	msErrOtherFence = errors.New("fenced by the monitor again")
)

// msSet is a status for the monitor to pass to MonitorView.Set. done is
// closed when Set returns.
type msSet struct {
	s    Status
	done chan struct{}
}

// msControl drives the monitor of one instance.
type msControl struct {
	// views receives the view of every run of the monitor.
	views chan MonitorView
	sets  chan msSet
	// ret makes the run return the value.
	ret chan error
	// refreshed receives a value when the run sees MonitorView.Refresh.
	refreshed chan struct{}
}

// msMonitor is a Monitor driven by a test: it reports the statuses the test
// sends and returns when the test asks.
type msMonitor struct {
	ctl map[string]*msControl
}

var _ Monitor = (*msMonitor)(nil)

func msNewMonitor(names ...string) *msMonitor {
	m := &msMonitor{ctl: map[string]*msControl{}}
	for _, name := range names {
		m.ctl[name] = &msControl{
			views:     make(chan MonitorView, 4),
			sets:      make(chan msSet),
			ret:       make(chan error),
			refreshed: make(chan struct{}, 1),
		}
	}
	return m
}

func (m *msMonitor) Run(ctx context.Context, v MonitorView) error {
	c := m.ctl[v.Name()]
	select {
	case c.views <- v:
	case <-ctx.Done():
		return nil
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case req := <-c.sets:
			v.Set(req.s)
			close(req.done)
		case err := <-c.ret:
			return err
		case <-v.Refresh():
			select {
			case c.refreshed <- struct{}{}:
			default:
			}
		}
	}
}

// started waits for a new run of the monitor and returns its view.
func (c *msControl) started(t *testing.T) MonitorView {
	t.Helper()
	select {
	case v := <-c.views:
		return v
	case <-time.After(msTimeout):
		require.FailNow(t, "the monitor has not started")
		return nil
	}
}

// set makes the running monitor pass the status to Set and waits for Set to
// return.
func (c *msControl) set(t *testing.T, s Status) {
	t.Helper()
	req := msSet{s: s, done: make(chan struct{})}
	select {
	case c.sets <- req:
	case <-time.After(msTimeout):
		require.FailNow(t, "the monitor does not take a status")
	}
	select {
	case <-req.done:
	case <-time.After(msTimeout):
		require.FailNow(t, "Set has not returned")
	}
}

// stop makes the running monitor return err.
func (c *msControl) stop(t *testing.T, err error) {
	t.Helper()
	select {
	case c.ret <- err:
	case <-time.After(msTimeout):
		require.FailNow(t, "the monitor does not return")
	}
}

// msNewPool creates a pool with the monitor. The instances become ready only
// when the monitor reports their status.
func msNewPool(t *testing.T, m Monitor, insts ...Instance[zone]) *Pool[zone] {
	t.Helper()
	opts := testOpts()
	opts.Monitor = m
	opts.CheckInterval = time.Hour
	p, err := New(opts, insts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// msEvents receives the events of a pool in their order.
type msEvents chan Event[zone]

func msSubscribe(t *testing.T, p *Pool[zone]) msEvents {
	t.Helper()
	ch := make(msEvents, 128)
	cancel := p.Subscribe(func(ev Event[zone]) { ch <- ev })
	t.Cleanup(cancel)
	return ch
}

// next returns the next event.
func (ch msEvents) next(t *testing.T) Event[zone] {
	t.Helper()
	select {
	case ev := <-ch:
		return ev
	case <-time.After(msTimeout):
		require.FailNow(t, "no event")
		return Event[zone]{}
	}
}

// msState returns the state of the instance a.
func msState(t *testing.T, p *Pool[zone]) InstanceState[zone] {
	t.Helper()
	st, ok := p.Instance("a")
	require.True(t, ok, "no instance a")
	return st
}

// msReady starts a single instance pool with the status as the first one.
func msReady(t *testing.T, s Status) (*Pool[zone], *msControl, msEvents) {
	t.Helper()
	m := msNewMonitor("a")
	p := msNewPool(t, m, silentInstance("a"))
	c := m.ctl["a"]
	c.started(t)
	evs := msSubscribe(t, p)
	c.set(t, s)
	ev := evs.next(t)
	require.Equal(t, EventReady, ev.Kind)
	return p, c, evs
}

// A monitor that returns nil before its context is canceled has stopped by
// itself: the instance goes down with errMonitorStopped, and the pool
// reconnects and runs the monitor again.
func TestMonitorStatus_NilReturnReconnects(t *testing.T) {
	p, c, evs := msReady(t, Status{Role: RoleMaster})
	before := msState(t, p)
	require.Equal(t, HealthReady, before.Health)
	oldConn := connOf(p, "a")
	require.NotNil(t, oldConn)

	c.stop(t, nil)
	ev := evs.next(t)
	require.Equal(t, EventDown, ev.Kind)
	require.ErrorIs(t, ev.New.Err, errMonitorStopped)
	assert.Equal(t, HealthDown, ev.New.Health)
	assert.Equal(t, RoleUnknown, ev.New.Role)

	// The pool reconnects and runs the monitor for the new connection.
	v := c.started(t)
	assert.Greater(t, msState(t, p).Attempts, before.Attempts)
	assert.NotSame(t, oldConn, v.Conn())
	assert.True(t, oldConn.ClosedNow(), "the old connection is closed")
	c.set(t, Status{Role: RoleReplica})
	ev = evs.next(t)
	require.Equal(t, EventReady, ev.Kind)
	assert.Equal(t, RoleReplica, ev.New.Role)
	st := msState(t, p)
	assert.Equal(t, HealthReady, st.Health)
	assert.NoError(t, st.Err)
}

// The first status makes the instance ready with a single EventReady that
// carries the role, the fence and the latency of the status.
func TestMonitorStatus_FirstSetReady(t *testing.T) {
	m := msNewMonitor("a")
	p := msNewPool(t, m, silentInstance("a"))
	c := m.ctl["a"]
	c.started(t)
	evs := msSubscribe(t, p)

	until := time.Now().Add(time.Hour)
	c.set(t, Status{Role: RoleReplica, Fenced: true, FencedUntil: until,
		Err: msErrFence, Latency: 3 * time.Millisecond})

	ev := evs.next(t)
	require.Equal(t, EventReady, ev.Kind)
	assert.Equal(t, "a", ev.Name)
	assert.Equal(t, HealthReady, ev.New.Health)
	assert.Equal(t, RoleReplica, ev.New.Role)
	assert.True(t, ev.New.Fenced)
	assert.True(t, until.Equal(ev.New.FencedUntil))
	require.ErrorIs(t, ev.New.Err, msErrFence)
	assert.Equal(t, 3*time.Millisecond, ev.New.CheckLatency)

	// The state is visible when Set returns.
	st := msState(t, p)
	assert.Equal(t, HealthReady, st.Health)
	assert.Equal(t, RoleReplica, st.Role)
	assert.True(t, st.Fenced)
	assert.Equal(t, 3*time.Millisecond, st.CheckLatency)

	// The next event is the one of the next status: the first status has
	// produced EventReady only.
	c.set(t, Status{Role: RoleReplica})
	assert.Equal(t, EventUnfenced, evs.next(t).Kind)
}

// A status that changes both the role and the fence produces
// EventRoleChanged and then EventFenced, and nothing else.
func TestMonitorStatus_RoleAndFenceOrder(t *testing.T) {
	p, c, evs := msReady(t, Status{Role: RoleMaster})

	c.set(t, Status{Role: RoleReplica, Fenced: true, Err: msErrFence})
	st := msState(t, p)
	assert.Equal(t, RoleReplica, st.Role)
	assert.True(t, st.Fenced)

	ev := evs.next(t)
	require.Equal(t, EventRoleChanged, ev.Kind)
	assert.Equal(t, RoleMaster, ev.Old.Role)
	assert.Equal(t, RoleReplica, ev.New.Role)
	assert.False(t, ev.New.Fenced)

	ev = evs.next(t)
	require.Equal(t, EventFenced, ev.Kind)
	assert.Equal(t, RoleReplica, ev.Old.Role)
	assert.False(t, ev.Old.Fenced)
	assert.True(t, ev.New.Fenced)
	require.ErrorIs(t, ev.New.Err, msErrFence)

	c.set(t, Status{Role: RoleReplica})
	assert.Equal(t, EventUnfenced, evs.next(t).Kind)
}

// A fence extended to a later time publishes a new snapshot with the new
// FencedUntil, but it is not an event.
func TestMonitorStatus_ExtendedFenceIsSilent(t *testing.T) {
	p, c, evs := msReady(t, Status{Role: RoleMaster})

	first := time.Now().Add(time.Minute)
	c.set(t, Status{Role: RoleMaster, Fenced: true, FencedUntil: first, Err: msErrFence})
	ev := evs.next(t)
	require.Equal(t, EventFenced, ev.Kind)
	assert.True(t, first.Equal(ev.New.FencedUntil))

	snapshot := p.view.Load()
	later := first.Add(time.Minute)
	c.set(t, Status{Role: RoleMaster, Fenced: true, FencedUntil: later, Err: msErrFence})
	assert.NotSame(t, snapshot, p.view.Load(), "the extended fence is published")
	st := msState(t, p)
	assert.True(t, st.Fenced)
	assert.True(t, later.Equal(st.FencedUntil), st.FencedUntil)

	// The next event is the end of the fence, after the extended one.
	c.set(t, Status{Role: RoleMaster})
	ev = evs.next(t)
	require.Equal(t, EventUnfenced, ev.Kind)
	assert.True(t, later.Equal(ev.Old.FencedUntil), ev.Old.FencedUntil)
	assert.True(t, ev.New.FencedUntil.IsZero())
}

// A repeated status, fenced or not, neither emits an event nor publishes a
// new snapshot.
func TestMonitorStatus_RepeatedSetIsSilent(t *testing.T) {
	p, c, evs := msReady(t, Status{Role: RoleMaster})

	snapshot := p.view.Load()
	c.set(t, Status{Role: RoleMaster})
	assert.Same(t, snapshot, p.view.Load())

	until := time.Now().Add(time.Minute)
	fenced := Status{Role: RoleMaster, Fenced: true, FencedUntil: until, Err: msErrFence}
	c.set(t, fenced)
	// The repeated status has emitted nothing before the fence.
	require.Equal(t, EventFenced, evs.next(t).Kind)

	snapshot = p.view.Load()
	c.set(t, fenced)
	assert.Same(t, snapshot, p.view.Load())

	c.set(t, Status{Role: RoleMaster})
	require.Equal(t, EventUnfenced, evs.next(t).Kind)
}

// A zero latency keeps the previous CheckLatency, and a non-zero one
// replaces it, even without other changes.
func TestMonitorStatus_Latency(t *testing.T) {
	p, c, _ := msReady(t, Status{Role: RoleMaster, Latency: 5 * time.Millisecond})
	assert.Equal(t, 5*time.Millisecond, msState(t, p).CheckLatency)

	c.set(t, Status{Role: RoleMaster})
	assert.Equal(t, 5*time.Millisecond, msState(t, p).CheckLatency)

	c.set(t, Status{Role: RoleMaster, Latency: 7 * time.Millisecond})
	assert.Equal(t, 7*time.Millisecond, msState(t, p).CheckLatency)

	c.set(t, Status{Role: RoleReplica})
	assert.Equal(t, 7*time.Millisecond, msState(t, p).CheckLatency)

	c.set(t, Status{Role: RoleMaster, Latency: 9 * time.Millisecond})
	assert.Equal(t, 9*time.Millisecond, msState(t, p).CheckLatency)
}

// An event carries the latency of the last status, as Pool.Instance
// reports it, also when only the latency has changed since the last event.
func TestMonitorStatus_EventCarriesLastLatency(t *testing.T) {
	p, c, evs := msReady(t, Status{Role: RoleMaster, Latency: 5 * time.Millisecond})

	c.set(t, Status{Role: RoleMaster, Latency: 7 * time.Millisecond})
	c.set(t, Status{Role: RoleReplica})
	ev := evs.next(t)
	require.Equal(t, EventRoleChanged, ev.Kind)
	assert.Equal(t, msState(t, p).CheckLatency, ev.New.CheckLatency)
	assert.Equal(t, 7*time.Millisecond, ev.New.CheckLatency)

	c.set(t, Status{Role: RoleReplica, Latency: 11 * time.Millisecond})
	c.set(t, Status{Role: RoleReplica, Fenced: true})
	ev = evs.next(t)
	require.Equal(t, EventFenced, ev.Kind)
	assert.Equal(t, 11*time.Millisecond, ev.New.CheckLatency)
}

// The error of a status is the reason of a fence: it is ignored unless the
// status is fenced, and a status without the fence clears it.
func TestMonitorStatus_ErrIgnoredUnlessFenced(t *testing.T) {
	m := msNewMonitor("a")
	p := msNewPool(t, m, silentInstance("a"))
	c := m.ctl["a"]
	c.started(t)
	evs := msSubscribe(t, p)

	c.set(t, Status{Role: RoleMaster, Err: msErrFence, FencedUntil: time.Now().Add(time.Hour)})
	ev := evs.next(t)
	require.Equal(t, EventReady, ev.Kind)
	require.NoError(t, ev.New.Err)
	assert.False(t, ev.New.Fenced)
	assert.True(t, ev.New.FencedUntil.IsZero())
	st := msState(t, p)
	require.NoError(t, st.Err)
	assert.True(t, st.FencedUntil.IsZero())

	// Not fenced: the error does not change anything.
	snapshot := p.view.Load()
	c.set(t, Status{Role: RoleMaster, Err: msErrOtherFence})
	assert.Same(t, snapshot, p.view.Load())
	require.NoError(t, msState(t, p).Err)

	c.set(t, Status{Role: RoleMaster, Fenced: true, Err: msErrFence})
	ev = evs.next(t)
	require.Equal(t, EventFenced, ev.Kind)
	require.ErrorIs(t, ev.New.Err, msErrFence)

	// A new reason of the same fence is seen by readers without an event.
	c.set(t, Status{Role: RoleMaster, Fenced: true, Err: msErrOtherFence})
	require.ErrorIs(t, msState(t, p).Err, msErrOtherFence)

	c.set(t, Status{Role: RoleMaster, Err: msErrOtherFence})
	ev = evs.next(t)
	require.Equal(t, EventUnfenced, ev.Kind)
	require.ErrorIs(t, ev.Old.Err, msErrOtherFence)
	require.NoError(t, ev.New.Err)
	require.NoError(t, msState(t, p).Err)
}

// Pool.Refresh reaches the monitor of the instance through
// MonitorView.Refresh.
func TestMonitorStatus_RefreshReachesMonitor(t *testing.T) {
	m := msNewMonitor("a", "b")
	p := msNewPool(t, m, silentInstance("a"), silentInstance("b"))
	a, b := m.ctl["a"], m.ctl["b"]
	a.started(t)
	b.started(t)
	a.set(t, Status{Role: RoleMaster})
	b.set(t, Status{Role: RoleReplica})

	for range 3 {
		require.NoError(t, p.Refresh("a"))
		select {
		case <-a.refreshed:
		case <-time.After(msTimeout):
			require.FailNow(t, "the monitor has not seen Refresh")
		}
	}
	select {
	case <-b.refreshed:
		require.FailNow(t, "Refresh of a has reached the monitor of b")
	default:
	}
	require.ErrorIs(t, p.Refresh("c"), ErrUnknownInstance)
}

const (
	// msWatchKey is the key of the pool watcher.
	msWatchKey = "ms.watched"
	// msRoleKey is the key an instance broadcasts its role with.
	msRoleKey = "ms.role"
)

// msNewFakePool creates a pool of fake instances with watchers support.
func msNewFakePool(t *testing.T, m Monitor, insts ...*pooltest.Instance) *Pool[zone] {
	t.Helper()
	members := make([]Instance[zone], 0, len(insts))
	for _, inst := range insts {
		members = append(members, Instance[zone]{Name: inst.Name(), Dialer: inst.Dialer()})
	}
	return msNewPool(t, m, members...)
}

// msWatchedOnly reports whether the pool watcher is registered on the
// connection of the instance and on no other one.
func msWatchedOnly(p *Pool[zone], w tarantool.Watcher, name string) func() bool {
	pw := w.(*poolWatcher)
	return func() bool {
		conn := connOf(p, name)
		pw.mu.Lock()
		defer pw.mu.Unlock()
		_, ok := pw.conns[conn]
		return conn != nil && ok && len(pw.conns) == 1
	}
}

// msWatchEvents receives the events of a pool watcher.
type msWatchEvents chan tarantool.WatchEvent

func (ch msWatchEvents) callback(ev tarantool.WatchEvent) { ch <- ev }

// await waits for the value from the connection of the instance.
func (ch msWatchEvents) await(t *testing.T, p *Pool[zone], name string, value string) {
	t.Helper()
	timeout := time.After(msTimeout)
	for {
		select {
		case ev := <-ch:
			if ev.Value == value && ev.Conn == connOf(p, name) {
				return
			}
		case <-timeout:
			require.FailNow(t, "no watch event", "%q from %s", value, name)
		}
	}
}

// A ModeRW pool watcher is registered on the instance a custom monitor
// reports as the master and moves when the monitor swaps the roles.
func TestMonitorStatus_WatcherFollowsRole(t *testing.T) {
	a, b := pooltest.NewInstance("a"), pooltest.NewInstance("b")
	m := msNewMonitor("a", "b")
	p := msNewFakePool(t, m, a, b)
	ca, cb := m.ctl["a"], m.ctl["b"]
	ca.started(t)
	cb.started(t)
	ca.set(t, Status{Role: RoleMaster})
	cb.set(t, Status{Role: RoleReplica})

	events := make(msWatchEvents, 64)
	w, err := p.NewWatcher(msWatchKey, events.callback, ModeRW)
	require.NoError(t, err)
	defer w.Unregister()

	require.Eventually(t, msWatchedOnly(p, w, "a"), msTimeout, time.Millisecond)
	a.Broadcast(msWatchKey, "on a")
	events.await(t, p, "a", "on a")

	ca.set(t, Status{Role: RoleReplica})
	cb.set(t, Status{Role: RoleMaster})
	require.Eventually(t, msWatchedOnly(p, w, "b"), msTimeout, time.Millisecond)
	b.Broadcast(msWatchKey, "on b")
	events.await(t, p, "b", "on b")

	cb.set(t, Status{Role: RoleReplica})
	ca.set(t, Status{Role: RoleMaster})
	require.Eventually(t, msWatchedOnly(p, w, "a"), msTimeout, time.Millisecond)
	a.Broadcast(msWatchKey, "on a again")
	events.await(t, p, "a", "on a again")
}

// msRoleMonitor takes the role from the value an instance broadcasts with
// msRoleKey and calls Set from the watch callback of its connection.
type msRoleMonitor struct{}

func (msRoleMonitor) Run(ctx context.Context, v MonitorView) error {
	w, err := v.Conn().NewWatcher(msRoleKey, func(ev tarantool.WatchEvent) {
		switch ev.Value {
		case "master":
			v.Set(Status{Role: RoleMaster})
		case "replica":
			v.Set(Status{Role: RoleReplica})
		}
	})
	if err != nil {
		return err
	}
	defer w.Unregister()
	<-ctx.Done()
	return nil
}

// A monitor may call Set from a watch callback of the connection: the pool
// watchers are resynced by the goroutine that serves the instance, so they
// follow the role without a deadlock.
func TestMonitorStatus_WatcherFollowsRoleSetInWatchCallback(t *testing.T) {
	a, b := pooltest.NewInstance("a"), pooltest.NewInstance("b")
	a.Broadcast(msRoleKey, "master")
	b.Broadcast(msRoleKey, "replica")
	p := msNewFakePool(t, msRoleMonitor{}, a, b)

	events := make(msWatchEvents, 64)
	w, err := p.NewWatcher(msWatchKey, events.callback, ModeRW)
	require.NoError(t, err)
	defer w.Unregister()

	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))
	require.Eventually(t, msWatchedOnly(p, w, "a"), msTimeout, time.Millisecond)
	a.Broadcast(msWatchKey, "on a")
	events.await(t, p, "a", "on a")

	a.Broadcast(msRoleKey, "replica")
	b.Broadcast(msRoleKey, "master")
	require.Eventually(t, msWatchedOnly(p, w, "b"), msTimeout, time.Millisecond)
	b.Broadcast(msWatchKey, "on b")
	events.await(t, p, "b", "on b")

	b.Broadcast(msRoleKey, "replica")
	a.Broadcast(msRoleKey, "master")
	require.Eventually(t, msWatchedOnly(p, w, "a"), msTimeout, time.Millisecond)
	a.Broadcast(msWatchKey, "on a again")
	events.await(t, p, "a", "on a again")
}

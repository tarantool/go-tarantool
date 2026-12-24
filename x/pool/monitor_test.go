package pool_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

const clusterStatusKey = "cluster.status"

var errPassiveCluster = errors.New("the cluster is passive")

// passiveMonitor fences an instance while it broadcasts that its cluster is
// passive. The role comes from the inner monitor.
type passiveMonitor struct {
	inner pool.Monitor
}

func (m passiveMonitor) Run(ctx context.Context, v pool.MonitorView) error {
	pv := &passiveView{MonitorView: v}
	w, err := v.Conn().NewWatcher(clusterStatusKey, func(ev tarantool.WatchEvent) {
		pv.setPassive(ev.Value == "passive")
	})
	if err != nil {
		return err
	}
	defer w.Unregister()
	return m.inner.Run(ctx, pv)
}

// passiveView merges the statuses of the inner monitor with the broadcast
// state of the cluster.
type passiveView struct {
	pool.MonitorView

	mu      sync.Mutex
	last    pool.Status
	known   bool
	passive bool
}

func (v *passiveView) Set(s pool.Status) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.last, v.known = s, true
	v.pushLocked()
}

func (v *passiveView) setPassive(passive bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.passive = passive
	v.last.Latency = 0
	if v.known {
		v.pushLocked()
	}
}

func (v *passiveView) pushLocked() {
	s := v.last
	if v.passive {
		s.Fenced = true
		s.Err = errPassiveCluster
	}
	v.MonitorView.Set(s)
}

// A monitor fences an instance by the state it publishes: the instance
// stays connected, and requests bypass it until the monitor ends the fence.
func TestMonitor_FencesWithoutReconnect(t *testing.T) {
	a, b := pooltest.NewInstance("a"), pooltest.NewInstance("b")
	a.SetResult("a")
	b.SetResult("b")
	p := newFencePool(t, pool.Opts[struct{}]{
		Monitor: passiveMonitor{inner: pool.DetectorMonitor{}},
	}, a, b)

	before, _ := p.Instance("a")
	a.Broadcast(clusterStatusKey, "passive")
	require.Eventually(t, func() bool { return fenced(p) }, 5*time.Second, time.Millisecond)

	served := a.Served(iproto.IPROTO_CALL)
	for range 10 {
		name, err := call(p)
		require.NoError(t, err)
		assert.Equal(t, "b", name)
	}
	assert.Equal(t, served, a.Served(iproto.IPROTO_CALL), "no request reaches a")

	st, _ := p.Instance("a")
	assert.Equal(t, pool.HealthReady, st.Health)
	assert.Equal(t, pool.RoleReplica, st.Role)
	assert.Equal(t, before.Attempts, st.Attempts, "the connection is kept")
	require.ErrorIs(t, st.Err, errPassiveCluster)
	assert.True(t, st.FencedUntil.IsZero(), "the monitor ends the fence, not a timer")

	a.Broadcast(clusterStatusKey, "active")
	require.Eventually(t, func() bool { return !fenced(p) }, 5*time.Second, time.Millisecond)
	seen := map[string]bool{}
	for range 4 {
		name, err := call(p)
		require.NoError(t, err)
		seen[name] = true
	}
	assert.Equal(t, map[string]bool{"a": true, "b": true}, seen)
}

// failingMonitor makes the instance ready and fails when asked.
type failingMonitor struct {
	fail chan error
}

func (m failingMonitor) Run(ctx context.Context, v pool.MonitorView) error {
	v.Set(pool.Status{Role: pool.RoleReplica})
	select {
	case <-ctx.Done():
		return nil
	case err := <-m.fail:
		return err
	}
}

// An error of the monitor makes the instance down, and the pool reconnects.
func TestMonitor_ErrorReconnects(t *testing.T) {
	a := pooltest.NewInstance("a")
	m := failingMonitor{fail: make(chan error, 1)}
	p := newFencePool(t, pool.Opts[struct{}]{
		Monitor:   m,
		Reconnect: pool.ExponentialBackoff{Min: 10 * time.Millisecond, Max: 10 * time.Millisecond},
	}, a)

	down := make(chan error, 1)
	cancel := p.Subscribe(func(ev pool.Event[struct{}]) {
		if ev.Kind == pool.EventDown {
			select {
			case down <- ev.New.Err:
			default:
			}
		}
	})
	defer cancel()

	before, _ := p.Instance("a")
	errBroken := errors.New("broken")
	m.fail <- errBroken
	select {
	case err := <-down:
		require.ErrorIs(t, err, errBroken)
	case <-time.After(5 * time.Second):
		t.Fatal("the instance is not down")
	}
	require.Eventually(t, func() bool {
		st, _ := p.Instance("a")
		return st.Health == pool.HealthReady && st.Attempts > before.Attempts
	}, 5*time.Second, time.Millisecond)
}

// Close waits for a probe of a fenced instance: it runs in the monitor of
// the instance, not in a goroutine of a timer.
func TestFence_CloseWaitsForProbe(t *testing.T) {
	a := pooltest.NewInstance("a")
	a.SetResult("a")
	var blocking, probing, returned atomic.Bool
	opts := fenceOpts(10 * time.Millisecond)
	opts.CheckTimeout = time.Hour
	opts.Fence.Probe = func(ctx context.Context, _ *tarantool.Connection) error {
		if !blocking.Load() {
			return nil
		}
		probing.Store(true)
		<-ctx.Done()
		returned.Store(true)
		return ctx.Err()
	}
	p := newFencePool(t, opts, a)

	blocking.Store(true)
	setPassive(a)
	_, err := call(p)
	require.True(t, isPassive(err), err)
	require.Eventually(t, probing.Load, 5*time.Second, time.Millisecond)

	require.NoError(t, p.Close())
	assert.True(t, returned.Load(), "Close has not waited for the probe")
}

func TestNew_MonitorWithDetector(t *testing.T) {
	_, err := pool.New(pool.Opts[struct{}]{
		Monitor:  pool.DetectorMonitor{},
		Detector: pool.BoxStatusDetector{},
	})
	require.ErrorIs(t, err, pool.ErrInvalidOpts)
}

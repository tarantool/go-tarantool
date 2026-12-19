package pool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

const mlTimeout = 5 * time.Second

var (
	mlErrBroken = errors.New("the monitor is broken")
	mlErrLate   = errors.New("a late status")
)

// mlLateStatus is the status that a goroutine leaked by a monitor reports
// after the monitor has stopped. It differs from every status the tests set
// in each field the pool keeps.
var mlLateStatus = Status{
	Role:    RoleReplica,
	Fenced:  true,
	Err:     mlErrLate,
	Latency: time.Hour,
}

// mlRun is a single call of mlMonitor.Run, driven by a test.
type mlRun struct {
	view MonitorView
	// fail makes Run return the error.
	fail chan error
	// canceled is closed when Run sees its context canceled.
	canceled chan struct{}
	// returned is closed when Run returns.
	returned chan struct{}
}

// isReturned reports whether Run has returned.
func (r *mlRun) isReturned() bool {
	select {
	case <-r.returned:
		return true
	default:
		return false
	}
}

// mlMonitor passes every call of Run to the test and never calls Set by
// itself: the test calls it through the view.
type mlMonitor struct {
	runs chan *mlRun
	// hold, if not nil, keeps Run from returning after its context is
	// canceled until it is closed.
	hold chan struct{}
}

var _ Monitor = (*mlMonitor)(nil)

func mlNewMonitor() *mlMonitor {
	return &mlMonitor{runs: make(chan *mlRun, 16)}
}

func (m *mlMonitor) Run(ctx context.Context, v MonitorView) error {
	r := &mlRun{
		view:     v,
		fail:     make(chan error, 1),
		canceled: make(chan struct{}),
		returned: make(chan struct{}),
	}
	defer close(r.returned)

	select {
	case m.runs <- r:
	case <-ctx.Done():
		return nil
	}
	select {
	case err := <-r.fail:
		return err
	case <-ctx.Done():
	}
	close(r.canceled)
	if m.hold != nil {
		<-m.hold
	}
	return nil
}

// next returns the next call of Run.
func (m *mlMonitor) next(t *testing.T) *mlRun {
	t.Helper()
	select {
	case r := <-m.runs:
		return r
	case <-time.After(mlTimeout):
		t.Fatal("the monitor has not been started")
		return nil
	}
}

// mlNewPool creates a pool of the instances with the monitor.
func mlNewPool(t *testing.T, m Monitor, insts ...*pooltest.Instance) *Pool[zone] {
	t.Helper()
	opts := testOpts()
	opts.Monitor = m
	members := make([]Instance[zone], 0, len(insts))
	for _, inst := range insts {
		members = append(members, mlMember(inst))
	}
	p, err := New(opts, members...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func mlMember(inst *pooltest.Instance) Instance[zone] {
	return Instance[zone]{Name: inst.Name(), Dialer: inst.Dialer()}
}

// mlEndpoint returns the current endpoint of the instance.
func mlEndpoint(t *testing.T, p *Pool[zone], name string) *endpoint[zone] {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	e := p.ends[name]
	require.NotNil(t, e, "no endpoint %q", name)
	return e
}

// mlState is everything a status of a monitor may change in an endpoint.
type mlState struct {
	st           InstanceState[zone]
	conn         *tarantool.Connection
	checkLatency time.Duration
}

func mlStateOf(p *Pool[zone], e *endpoint[zone]) mlState {
	p.mu.Lock()
	defer p.mu.Unlock()
	return mlState{
		st:           e.st,
		conn:         e.conn,
		checkLatency: time.Duration(e.checkLatency.Load()),
	}
}

// mlHealth waits until the instance has the health.
func mlHealth(t *testing.T, p *Pool[zone], name string, health Health) {
	t.Helper()
	require.Eventually(t, func() bool {
		st, ok := p.Instance(name)
		return ok && st.Health == health
	}, mlTimeout, time.Millisecond, "%q is not %v", name, health)
}

// mlLate reports a status and asks for results through the view of a
// stopped monitor, as a goroutine it has leaked would. It checks that
// nothing has changed in the endpoint.
func mlLate(t *testing.T, p *Pool[zone], e *endpoint[zone], stale MonitorView,
	observed *atomic.Int32) {
	t.Helper()
	before := mlStateOf(p, e)
	observer := e.observer.Load()

	stale.ObserveResults(nil)
	stale.Set(mlLateStatus)
	stale.ObserveResults(func(error) { observed.Add(1) })
	stale.Set(mlLateStatus)

	assert.Equal(t, before, mlStateOf(p, e), "a late status has changed the instance")
	assert.Same(t, observer, e.observer.Load(), "a late observer has replaced the current one")
}

// mlCall sends a call to the instance and checks that it succeeds.
func mlCall(t *testing.T, p *Pool[zone], name string) {
	t.Helper()
	_, err := p.DoOn(tarantool.NewCallRequest("f"), name).Get()
	require.NoError(t, err)
}

// A goroutine leaked by a monitor may call Set and ObserveResults after Run
// has returned, after the pool has been deactivated or after the instance
// has been removed. Such calls change nothing: the instance does not become
// ready or fenced, its role stays, and the observer of the next connection
// keeps receiving the results of its requests while the stale one receives
// none.
func TestMonitorLifecycle_LateSetIsIgnored(t *testing.T) {
	cases := []struct {
		name string
		// ready makes the first monitor report a status before it stops.
		ready bool
		// stop stops the first monitor and waits until the instance has
		// left.
		stop func(t *testing.T, p *Pool[zone], r *mlRun)
		// resume brings the instance back; it returns a function that waits
		// for the end of the resume after the new monitor reports a status.
		resume func(t *testing.T, p *Pool[zone], inst *pooltest.Instance) func()
	}{
		{
			name:  "error before ready",
			ready: false,
			stop: func(t *testing.T, p *Pool[zone], r *mlRun) {
				t.Helper()
				r.fail <- mlErrBroken
				mlHealth(t, p, "a", HealthDown)
			},
			resume: mlNoResume,
		},
		{
			name:  "error after ready",
			ready: true,
			stop: func(t *testing.T, p *Pool[zone], r *mlRun) {
				t.Helper()
				r.fail <- mlErrBroken
				mlHealth(t, p, "a", HealthDown)
			},
			resume: mlNoResume,
		},
		{
			name:  "deactivate",
			ready: true,
			stop: func(t *testing.T, p *Pool[zone], _ *mlRun) {
				t.Helper()
				require.NoError(t, p.Deactivate(waitCtx(t)))
			},
			resume: func(t *testing.T, p *Pool[zone], _ *pooltest.Instance) func() {
				t.Helper()
				ctx := waitCtx(t)
				done := make(chan error, 1)
				go func() { done <- p.Activate(ctx) }()
				return func() {
					select {
					case err := <-done:
						require.NoError(t, err)
					case <-time.After(mlTimeout):
						t.Fatal("Activate has not returned")
					}
				}
			},
		},
		{
			name:  "remove",
			ready: true,
			stop: func(t *testing.T, p *Pool[zone], _ *mlRun) {
				t.Helper()
				require.NoError(t, p.Remove(waitCtx(t), "a"))
			},
			resume: func(t *testing.T, p *Pool[zone], inst *pooltest.Instance) func() {
				t.Helper()
				require.NoError(t, p.Add(mlMember(inst)))
				return func() {}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := pooltest.NewInstance("a")
			a.SetResult("a")
			m := mlNewMonitor()
			p := mlNewPool(t, m, a)

			stale := m.next(t)
			if tc.ready {
				stale.view.Set(Status{Role: RoleMaster})
				require.NoError(t, p.WaitInstance(waitCtx(t), "a"))
			}
			first := mlEndpoint(t, p, "a")
			tc.stop(t, p, stale)
			select {
			case <-stale.returned:
			case <-time.After(mlTimeout):
				t.Fatal("the monitor has not returned")
			}

			// The instance has left: a late status must not bring it back.
			var staleResults atomic.Int32
			mlLate(t, p, first, stale.view, &staleResults)
			assert.False(t, p.IsReady(ModeAny), "the instance is ready after a late status")

			// The next connection is ready: a late status must not change
			// it, and a late observer must not replace its observer.
			resumed := tc.resume(t, p, a)
			current := m.next(t)
			current.view.Set(Status{Role: RoleMaster})
			var currentResults atomic.Int32
			current.view.ObserveResults(func(error) { currentResults.Add(1) })
			resumed()
			require.NoError(t, p.WaitInstance(waitCtx(t), "a"))

			second := mlEndpoint(t, p, "a")
			mlLate(t, p, second, stale.view, &staleResults)
			if second != first {
				// A removed endpoint is not visible anymore, so the late
				// status is checked on it as well.
				mlLate(t, p, first, stale.view, &staleResults)
			}

			st, ok := p.Instance("a")
			require.True(t, ok)
			assert.Equal(t, HealthReady, st.Health)
			assert.Equal(t, RoleMaster, st.Role)
			assert.False(t, st.Fenced)

			mlCall(t, p, "a")
			assert.Equal(t, int32(1), currentResults.Load(),
				"the current monitor has not observed the result")
			assert.Zero(t, staleResults.Load(), "the stale monitor has observed a result")
		})
	}
}

func mlNoResume(*testing.T, *Pool[zone], *pooltest.Instance) func() {
	return func() {}
}

// A monitor that never calls Set leaves its instance connecting: WaitReady
// waits until its context expires. Remove, Deactivate and Close stop such a
// monitor and do not hang.
func TestMonitorLifecycle_NoStatusStaysConnecting(t *testing.T) {
	cases := []struct {
		name string
		stop func(p *Pool[zone]) error
		// health is the health of the instance after stop, if it is still
		// in the pool.
		health Health
	}{
		{
			name: "remove",
			stop: func(p *Pool[zone]) error {
				ctx, cancel := context.WithTimeout(context.Background(), mlTimeout)
				defer cancel()
				return p.Remove(ctx, "a")
			},
		},
		{
			name: "deactivate",
			stop: func(p *Pool[zone]) error {
				ctx, cancel := context.WithTimeout(context.Background(), mlTimeout)
				defer cancel()
				return p.Deactivate(ctx)
			},
			health: HealthParked,
		},
		{
			name: "close",
			stop: func(p *Pool[zone]) error { return p.Close() },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := pooltest.NewInstance("a")
			m := mlNewMonitor()
			p := mlNewPool(t, m, a)
			r := m.next(t)

			st, ok := p.Instance("a")
			require.True(t, ok)
			assert.Equal(t, HealthConnecting, st.Health)

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			require.ErrorIs(t, p.WaitReady(ctx, ModeAny), context.DeadlineExceeded)
			st, _ = p.Instance("a")
			assert.Equal(t, HealthConnecting, st.Health)
			assert.False(t, r.isReturned(), "the monitor has been stopped")

			done := make(chan error, 1)
			go func() { done <- tc.stop(p) }()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(mlTimeout):
				t.Fatal("the pool hangs on a monitor without a status")
			}
			select {
			case <-r.returned:
			case <-time.After(mlTimeout):
				t.Fatal("the monitor has not been stopped")
			}
			if tc.health != 0 {
				st, _ = p.Instance("a")
				assert.Equal(t, tc.health, st.Health)
			}
		})
	}
}

// mlCheckStopWaitsForRun checks that stop does not return until Run of the
// monitor of the ready instance a has returned. The monitor holds Run after
// its context is canceled, so a stop that does not wait for it returns
// while Run is still running.
func mlCheckStopWaitsForRun(t *testing.T, stop func(p *Pool[zone]) error) {
	t.Helper()
	a := pooltest.NewInstance("a")
	m := mlNewMonitor()
	m.hold = make(chan struct{})
	p := mlNewPool(t, m, a)
	var once sync.Once
	release := func() { once.Do(func() { close(m.hold) }) }
	// Runs before the pool is closed: cleanups run in reverse order.
	t.Cleanup(release)

	r := m.next(t)
	r.view.Set(Status{Role: RoleMaster})
	require.NoError(t, p.WaitInstance(waitCtx(t), "a"))

	done := make(chan error, 1)
	go func() { done <- stop(p) }()

	select {
	case <-r.canceled:
	case <-time.After(mlTimeout):
		t.Fatal("the monitor has not been canceled")
	}
	// Run is held now, so the call must not return. A short wait is enough
	// to catch a call that does not wait for Run: it returns at once.
	select {
	case err := <-done:
		t.Fatalf("the call has returned while Run is running: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	release()
	select {
	case err := <-done:
		require.NoError(t, err)
		assert.True(t, r.isReturned(), "the call has returned before Run")
	case <-time.After(mlTimeout):
		t.Fatal("the call has not returned after Run")
	}
}

// Remove and Close wait for Run of the monitor to return: when the call
// returns, Run has returned.
func TestMonitorLifecycle_StopWaitsForRun(t *testing.T) {
	t.Run("remove", func(t *testing.T) {
		ctx := waitCtx(t)
		mlCheckStopWaitsForRun(t, func(p *Pool[zone]) error { return p.Remove(ctx, "a") })
	})
	t.Run("close", func(t *testing.T) {
		mlCheckStopWaitsForRun(t, func(p *Pool[zone]) error { return p.Close() })
	})
}

// Deactivate waits for Run of the monitor to return: when it returns, every
// instance is parked and its monitor has stopped.
func TestMonitorLifecycle_DeactivateWaitsForRun(t *testing.T) {
	ctx := waitCtx(t)
	mlCheckStopWaitsForRun(t, func(p *Pool[zone]) error { return p.Deactivate(ctx) })
}

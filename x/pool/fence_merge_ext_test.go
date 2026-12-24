package pool_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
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

var fmErrMonitor = errors.New("fenced by the monitor")

// fmMonitor is a monitor driven by the test: it reports a replica and then
// runs the commands of the test with its view.
type fmMonitor struct {
	// start, if set, is called with the view before the first status.
	start func(v pool.MonitorView)
	cmds  chan fmCmd
}

type fmCmd struct {
	fn   func(v pool.MonitorView)
	done chan struct{}
}

func fmNewMonitor() *fmMonitor {
	return &fmMonitor{cmds: make(chan fmCmd)}
}

func (m *fmMonitor) Run(ctx context.Context, v pool.MonitorView) error {
	if m.start != nil {
		m.start(v)
	}
	v.Set(pool.Status{Role: pool.RoleReplica})
	for {
		select {
		case <-ctx.Done():
			return nil
		case c := <-m.cmds:
			c.fn(v)
			close(c.done)
		}
	}
}

// do runs fn with the view of the connection and waits until it returns.
func (m *fmMonitor) do(t *testing.T, fn func(v pool.MonitorView)) {
	t.Helper()
	c := fmCmd{fn: fn, done: make(chan struct{})}
	timeout := time.After(5 * time.Second)
	select {
	case m.cmds <- c:
	case <-timeout:
		t.Fatal("the monitor does not run")
	}
	select {
	case <-c.done:
	case <-timeout:
		t.Fatal("the command of the monitor does not return")
	}
}

// set makes the monitor report the status.
func (m *fmMonitor) set(t *testing.T, s pool.Status) {
	t.Helper()
	m.do(t, func(v pool.MonitorView) { v.Set(s) })
}

// fmFence returns the fence of the instance a.
func fmState(t *testing.T, p *pool.Pool[struct{}]) pool.InstanceState[struct{}] {
	t.Helper()
	st, ok := p.Instance("a")
	require.True(t, ok)
	return st
}

// fmDoOn sends a call to the instance a, fenced or not.
func fmDoOn(p *pool.Pool[struct{}]) error {
	_, err := p.DoOn(tarantool.NewCallRequest("f"), "a").Get()
	return err
}

// fmHasLog reports whether the log has the record.
func fmHasLog(logs *msgLog, record string) bool {
	return slices.Contains(logs.fenceMsgs(), record)
}

// TestFenceMerge_MonitorEndsFirst checks that the instance stays fenced
// when the monitor ends its fence while the error fence is still active,
// with FencedUntil and Err of the error fence, and returns to routing only
// when the error fence is over. The probe holds the error fence while the
// test checks the state.
func TestFenceMerge_MonitorEndsFirst(t *testing.T) {
	a := pooltest.NewInstance("a")
	a.SetResult("a")
	m := fmNewMonitor()

	var gated atomic.Bool
	probing := make(chan struct{}, 1)
	release := make(chan error)
	opts := fenceOpts(10 * time.Millisecond)
	opts.Monitor = m
	opts.CheckTimeout = time.Hour
	opts.Fence.Probe = func(ctx context.Context, _ *tarantool.Connection) error {
		if !gated.Load() {
			return nil
		}
		select {
		case probing <- struct{}{}:
		default:
		}
		select {
		case err := <-release:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	p := newFencePool(t, opts, a)
	gated.Store(true)

	innerUntil := time.Now().Add(time.Hour)
	m.set(t, pool.Status{Role: pool.RoleReplica, Fenced: true, FencedUntil: innerUntil,
		Err: fmErrMonitor})
	st := fmState(t, p)
	require.True(t, st.Fenced)
	assert.True(t, innerUntil.Equal(st.FencedUntil))
	require.ErrorIs(t, st.Err, fmErrMonitor)

	// DoOn reaches the instance fenced by the monitor, and its error fences
	// the instance as well.
	setPassive(a)
	start := time.Now()
	err := fmDoOn(p)
	require.True(t, isPassive(err), err)
	st = fmState(t, p)
	require.True(t, st.Fenced)
	assert.True(t, innerUntil.Equal(st.FencedUntil), "the later time wins")
	require.ErrorIs(t, st.Err, fmErrMonitor, "the error of the monitor wins")

	// The error fence is over in time, but the probe has not answered yet.
	select {
	case <-probing:
	case <-time.After(5 * time.Second):
		t.Fatal("the instance is not probed")
	}

	m.set(t, pool.Status{Role: pool.RoleReplica})
	st = fmState(t, p)
	require.True(t, st.Fenced, "the error fence is still active")
	assert.True(t, isPassive(st.Err), st.Err)
	assert.False(t, st.FencedUntil.Before(start.Add(10*time.Millisecond)),
		"FencedUntil is the end of the error fence: %v", st.FencedUntil)
	assert.True(t, st.FencedUntil.Before(innerUntil),
		"FencedUntil is the end of the error fence: %v", st.FencedUntil)
	_, err = call(p)
	require.ErrorIs(t, err, pool.ErrNoInstance)

	a.SetResult("a")
	release <- nil
	require.Eventually(t, func() bool { return !fenced(p) }, 5*time.Second, time.Millisecond)
	st = fmState(t, p)
	require.NoError(t, st.Err)
	assert.True(t, st.FencedUntil.IsZero())
	name, err := call(p)
	require.NoError(t, err)
	assert.Equal(t, "a", name)
}

// TestFenceMerge_MonitorEndsFirstTimer checks with the timer of the error
// fence only, without a probe, that the end of the fence of the monitor does
// not end the error fence: the instance is unfenced once, not earlier than
// the error fence expires.
func TestFenceMerge_MonitorEndsFirstTimer(t *testing.T) {
	const fence = 200 * time.Millisecond
	a := pooltest.NewInstance("a")
	a.SetResult("a")
	m := fmNewMonitor()
	opts := fenceOpts(fence)
	opts.Monitor = m
	p := newFencePool(t, opts, a)

	type fmEvent struct {
		kind pool.EventKind
		at   time.Time
	}
	var (
		mu     sync.Mutex
		events []fmEvent
	)
	cancel := p.Subscribe(func(ev pool.Event[struct{}]) {
		if ev.Kind != pool.EventFenced && ev.Kind != pool.EventUnfenced {
			return
		}
		mu.Lock()
		events = append(events, fmEvent{kind: ev.Kind, at: time.Now()})
		mu.Unlock()
	})
	defer cancel()

	m.set(t, pool.Status{Role: pool.RoleReplica, Fenced: true, Err: fmErrMonitor})
	setPassive(a)
	start := time.Now()
	err := fmDoOn(p)
	require.True(t, isPassive(err), err)
	m.set(t, pool.Status{Role: pool.RoleReplica})

	require.Eventually(t, func() bool { return !fenced(p) }, 5*time.Second, time.Millisecond)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(events) == 2
	}, 5*time.Second, time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, pool.EventFenced, events[0].kind)
	assert.Equal(t, pool.EventUnfenced, events[1].kind)
	assert.False(t, events[1].at.Before(start.Add(fence)),
		"unfenced %v after the error, before the error fence expired",
		events[1].at.Sub(start))
}

// TestFenceMerge_ErrorFenceExpiresFirst checks that the instance stays
// fenced when the error fence expires while the monitor still fences it,
// with FencedUntil and Err of the monitor, and returns to routing at once
// when the monitor ends its fence.
func TestFenceMerge_ErrorFenceExpiresFirst(t *testing.T) {
	for _, tc := range []struct {
		name       string
		innerUntil time.Time
	}{
		{name: "indefinite"},
		{name: "timed", innerUntil: time.Now().Add(time.Hour)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := pooltest.NewInstance("a")
			a.SetResult("a")
			m := fmNewMonitor()
			logs := &msgLog{}
			opts := fenceOpts(10 * time.Millisecond)
			opts.Monitor = m
			opts.Logger = slog.New(logs)
			p := newFencePool(t, opts, a)

			m.set(t, pool.Status{Role: pool.RoleReplica, Fenced: true,
				FencedUntil: tc.innerUntil, Err: fmErrMonitor})
			setPassive(a)
			err := fmDoOn(p)
			require.True(t, isPassive(err), err)
			require.True(t, fmHasLog(logs, "WARN "+pool.LogMsgInstanceFenced),
				"the error fences the instance: %v", logs.fenceMsgs())

			require.Eventually(t, func() bool {
				return fmHasLog(logs, "DEBUG "+pool.LogMsgInstanceFenceExpired)
			}, 5*time.Second, time.Millisecond)

			st := fmState(t, p)
			require.True(t, st.Fenced, "the monitor still fences")
			assert.True(t, tc.innerUntil.Equal(st.FencedUntil),
				"FencedUntil: want %v, got %v", tc.innerUntil, st.FencedUntil)
			require.ErrorIs(t, st.Err, fmErrMonitor)
			served := a.Served(iproto.IPROTO_CALL)
			_, err = call(p)
			require.ErrorIs(t, err, pool.ErrNoInstance)
			assert.Equal(t, served, a.Served(iproto.IPROTO_CALL))

			a.SetResult("a")
			m.set(t, pool.Status{Role: pool.RoleReplica})
			st = fmState(t, p)
			require.False(t, st.Fenced)
			require.NoError(t, st.Err)
			assert.True(t, st.FencedUntil.IsZero())
			name, err := call(p)
			require.NoError(t, err)
			assert.Equal(t, "a", name)
		})
	}
}

// TestFenceMerge_InstanceState checks that InstanceState.FencedUntil and Err
// of an instance fenced by both the monitor and the errors reflect the
// merge: an indefinite fence of the monitor wins, otherwise the later time
// does, and the error of the monitor wins if it is set.
func TestFenceMerge_InstanceState(t *testing.T) {
	const fence = time.Minute
	cases := []struct {
		name string
		// inner returns the status of the monitor; errUntil is the end of
		// the error fence.
		inner     func(errUntil time.Time) pool.Status
		wantInner bool // FencedUntil is the one of the monitor.
		wantErr   error
	}{
		{
			name:    "not fenced by the monitor",
			inner:   func(time.Time) pool.Status { return pool.Status{} },
			wantErr: nil,
		},
		{
			name: "indefinite with an error",
			inner: func(time.Time) pool.Status {
				return pool.Status{Fenced: true, Err: fmErrMonitor}
			},
			wantInner: true,
			wantErr:   fmErrMonitor,
		},
		{
			name: "indefinite without an error",
			inner: func(time.Time) pool.Status {
				return pool.Status{Fenced: true}
			},
			wantInner: true,
		},
		{
			name: "later without an error",
			inner: func(errUntil time.Time) pool.Status {
				return pool.Status{Fenced: true, FencedUntil: errUntil.Add(time.Hour)}
			},
			wantInner: true,
		},
		{
			name: "earlier with an error",
			inner: func(errUntil time.Time) pool.Status {
				return pool.Status{Fenced: true, FencedUntil: errUntil.Add(-time.Second),
					Err: fmErrMonitor}
			},
			wantErr: fmErrMonitor,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := pooltest.NewInstance("a")
			a.SetResult("a")
			m := fmNewMonitor()
			opts := fenceOpts(fence)
			opts.Monitor = m
			p := newFencePool(t, opts, a)

			setPassive(a)
			_, err := call(p)
			require.True(t, isPassive(err), err)
			st := fmState(t, p)
			require.True(t, st.Fenced)
			errUntil := st.FencedUntil
			require.False(t, errUntil.IsZero())

			inner := tc.inner(errUntil)
			inner.Role = pool.RoleReplica
			m.set(t, inner)

			st = fmState(t, p)
			require.True(t, st.Fenced)
			wantUntil := errUntil
			if tc.wantInner {
				wantUntil = inner.FencedUntil
			}
			assert.True(t, wantUntil.Equal(st.FencedUntil),
				"FencedUntil: want %v, got %v", wantUntil, st.FencedUntil)
			if tc.wantErr != nil {
				require.ErrorIs(t, st.Err, tc.wantErr)
			} else {
				assert.True(t, isPassive(st.Err), st.Err)
			}
		})
	}
}

// fmResult is a result seen by the observer of the inner monitor, with the
// fence of the instance at that moment.
type fmResult struct {
	err    error
	fenced bool
}

// fmObserver keeps the results passed to the observer of the inner monitor.
type fmObserver struct {
	p       atomic.Pointer[pool.Pool[struct{}]]
	mu      sync.Mutex
	results []fmResult
}

func (o *fmObserver) observe(err error) {
	r := fmResult{err: err}
	if p := o.p.Load(); p != nil {
		st, _ := p.Instance("a")
		r.fenced = st.Fenced
	}
	o.mu.Lock()
	o.results = append(o.results, r)
	o.mu.Unlock()
}

func (o *fmObserver) take() []fmResult {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := o.results
	o.results = nil
	return out
}

// TestFenceMerge_ObserverChain checks that with Opts.Fence an inner monitor
// that observes results gets every result, successes and errors, after the
// fence logic has taken it into account, and that the fence logic keeps
// working when the inner monitor stops observing with ObserveResults(nil).
func TestFenceMerge_ObserverChain(t *testing.T) {
	a := pooltest.NewInstance("a")
	a.SetResult("a")
	obs := &fmObserver{}
	m := fmNewMonitor()
	m.start = func(v pool.MonitorView) { v.ObserveResults(obs.observe) }
	logs := &msgLog{}
	opts := fenceOpts(10 * time.Millisecond)
	opts.Monitor = m
	opts.Logger = slog.New(logs)
	p := newFencePool(t, opts, a)
	obs.p.Store(p)

	name, err := call(p)
	require.NoError(t, err)
	assert.Equal(t, "a", name)
	assert.Equal(t, []fmResult{{}}, obs.take())

	setPassive(a)
	_, err = call(p)
	require.True(t, isPassive(err), err)
	require.True(t, fenced(p), "the fence logic has seen the error")
	res := obs.take()
	require.Len(t, res, 1)
	assert.True(t, isPassive(res[0].err), res[0].err)
	assert.True(t, res[0].fenced, "the inner observer runs after the fence logic")

	// A success after the fence expires ends the series: the fence logic
	// has seen it.
	require.Eventually(t, func() bool { return !fenced(p) }, 5*time.Second, time.Millisecond)
	a.SetResult("a")
	_, err = call(p)
	require.NoError(t, err)
	assert.Equal(t, []fmResult{{}}, obs.take())
	assert.Equal(t, []string{
		"WARN " + pool.LogMsgInstanceFenced,
		"DEBUG " + pool.LogMsgInstanceFenceExpired,
		"INFO " + pool.LogMsgInstanceUnfenced,
	}, logs.fenceMsgs())

	m.do(t, func(v pool.MonitorView) { v.ObserveResults(nil) })

	setPassive(a)
	_, err = call(p)
	require.True(t, isPassive(err), err)
	require.True(t, fenced(p), "fencing works without the inner observer")

	require.Eventually(t, func() bool { return !fenced(p) }, 5*time.Second, time.Millisecond)
	a.SetResult("a")
	_, err = call(p)
	require.NoError(t, err)
	assert.Empty(t, obs.take(), "the inner observer is removed")
	assert.Equal(t, []string{
		"WARN " + pool.LogMsgInstanceFenced,
		"DEBUG " + pool.LogMsgInstanceFenceExpired,
		"INFO " + pool.LogMsgInstanceUnfenced,
		"WARN " + pool.LogMsgInstanceFenced,
		"DEBUG " + pool.LogMsgInstanceFenceExpired,
		"INFO " + pool.LogMsgInstanceUnfenced,
	}, logs.fenceMsgs())
}

package pool_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

const passiveMsg = "DML is blocked, cluster is passive"

// isPassive recognizes the error of an instance that does not serve
// requests now.
func isPassive(err error) bool {
	var se tarantool.ServerError
	return errors.As(err, &se) && se.Msg == passiveMsg
}

// setPassive makes the instance reject calls as an instance of a passive
// cluster does.
func setPassive(inst *pooltest.Instance) {
	inst.SetError(iproto.ER_PROC_LUA, passiveMsg)
}

// fenceOpts fences an instance for d, the same pause for every fencing.
func fenceOpts(d time.Duration) pool.Opts[struct{}] {
	return pool.Opts[struct{}]{Fence: pool.FenceOpts{
		IsFenced: isPassive,
		Backoff:  pool.ExponentialBackoff{Min: d, Max: d},
	}}
}

func newFencePool(t *testing.T, opts pool.Opts[struct{}],
	insts ...*pooltest.Instance) *pool.Pool[struct{}] {
	t.Helper()
	members := make([]pool.Instance[struct{}], 0, len(insts))
	for _, inst := range insts {
		inst.SetReadOnly(true)
		members = append(members, pool.Instance[struct{}]{Name: inst.Name(),
			Dialer: inst.Dialer()})
	}
	p, err := pool.New(opts, members...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	require.NoError(t, p.WaitFor(fenceCtx(t), pool.AllReady[struct{}]))
	return p
}

func fenceCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// call sends a read call and returns the name of the instance that served
// it, or the error.
func call(p *pool.Pool[struct{}]) (string, error) {
	var res []string
	if err := p.Do(tarantool.NewCallRequest("f"), pool.ModeRO).GetTyped(&res); err != nil {
		return "", err
	}
	return res[0], nil
}

// fenced reports whether the instance a is fenced.
func fenced(p *pool.Pool[struct{}]) bool {
	st, _ := p.Instance("a")
	return st.Fenced
}

// A replica of an active cluster that has lost its coordinator rejects
// requests: it is bypassed, and the other replica serves them.
func TestFence_BypassesRejectingInstance(t *testing.T) {
	a, b := pooltest.NewInstance("a"), pooltest.NewInstance("b")
	a.SetResult("a")
	b.SetResult("b")
	p := newFencePool(t, fenceOpts(time.Hour), a, b)

	var events []pool.Event[struct{}]
	var mu sync.Mutex
	cancel := p.Subscribe(func(ev pool.Event[struct{}]) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	})
	defer cancel()

	setPassive(a)
	// Round robin reaches a in two calls: one of them fails and fences it.
	var failed int
	for range 2 {
		if _, err := call(p); err != nil {
			require.True(t, isPassive(err), err)
			failed++
		}
	}
	require.Equal(t, 1, failed)

	st, _ := p.Instance("a")
	assert.True(t, st.Fenced)
	assert.Equal(t, pool.HealthReady, st.Health, "the connection is kept")
	assert.True(t, isPassive(st.Err), st.Err)
	assert.WithinDuration(t, time.Now().Add(time.Hour), st.FencedUntil, time.Minute)
	assert.Equal(t, 1, p.Summary().Fenced)
	assert.Equal(t, 2, p.Summary().Ready)

	for range 10 {
		name, err := call(p)
		require.NoError(t, err)
		assert.Equal(t, "b", name)
	}

	// DoOn still reaches the fenced instance, for example for diagnostics.
	_, err := p.DoOn(tarantool.NewCallRequest("f"), "a").Get()
	require.True(t, isPassive(err), err)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(events) > 0 && events[len(events)-1].Kind == pool.EventFenced
	}, 5*time.Second, time.Millisecond)
}

// Without other instances the mode has nothing to serve it.
func TestFence_LastInstance(t *testing.T) {
	a := pooltest.NewInstance("a")
	p := newFencePool(t, fenceOpts(time.Hour), a)

	setPassive(a)
	_, err := call(p)
	require.True(t, isPassive(err), err)

	assert.False(t, p.IsReady(pool.ModeRO))
	_, err = call(p)
	require.ErrorIs(t, err, pool.ErrNoInstance)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, p.WaitReady(ctx, pool.ModeRO), context.DeadlineExceeded)
}

// A fence expires, and the next request checks the instance again.
func TestFence_Expires(t *testing.T) {
	a := pooltest.NewInstance("a")
	a.SetResult("a")
	p := newFencePool(t, fenceOpts(20*time.Millisecond), a)

	setPassive(a)
	_, err := call(p)
	require.True(t, isPassive(err), err)
	require.True(t, fenced(p))

	require.Eventually(t, func() bool { return !fenced(p) },
		5*time.Second, time.Millisecond)
	_, err = call(p)
	require.True(t, isPassive(err), "the instance still rejects requests")
	require.True(t, fenced(p))

	a.SetResult("a")
	require.Eventually(t, func() bool { return !fenced(p) },
		5*time.Second, time.Millisecond)
	name, err := call(p)
	require.NoError(t, err)
	assert.Equal(t, "a", name)
	assert.False(t, fenced(p))
}

// Each fencing in a row lasts longer, and a request that succeeds resets
// the series.
func TestFence_Backoff(t *testing.T) {
	a := pooltest.NewInstance("a")
	a.SetResult("a")
	opts := pool.Opts[struct{}]{Fence: pool.FenceOpts{
		IsFenced: isPassive,
		Backoff:  pool.ExponentialBackoff{Min: 20 * time.Millisecond, Max: time.Hour},
	}}
	p := newFencePool(t, opts, a)

	// fenceFor fences the instance and returns the length of the fence.
	fenceFor := func() time.Duration {
		t.Helper()
		require.Eventually(t, func() bool { return !fenced(p) },
			5*time.Second, time.Millisecond)
		start := time.Now()
		_, err := call(p)
		require.True(t, isPassive(err), err)
		st, _ := p.Instance("a")
		require.True(t, st.Fenced)
		return st.FencedUntil.Sub(start)
	}

	setPassive(a)
	first := fenceFor()
	second := fenceFor()
	assert.Greater(t, second, first+first/2, "the second fence is about twice as long")

	a.SetResult("a")
	require.Eventually(t, func() bool { return !fenced(p) },
		5*time.Second, time.Millisecond)
	_, err := call(p)
	require.NoError(t, err)

	setPassive(a)
	assert.Less(t, fenceFor(), second, "the series starts over")
}

// A probe keeps the instance fenced while it rejects requests, so requests
// do not reach it, and returns it to routing when it serves them again.
func TestFence_Probe(t *testing.T) {
	a, b := pooltest.NewInstance("a"), pooltest.NewInstance("b")
	a.SetResult("a")
	b.SetResult("b")
	opts := fenceOpts(10 * time.Millisecond)
	opts.Fence.Probe = func(ctx context.Context, conn *tarantool.Connection) error {
		_, err := conn.Do(tarantool.NewCallRequest("probe").Context(ctx)).Get()
		return err
	}
	p := newFencePool(t, opts, a, b)

	setPassive(a)
	for !fenced(p) {
		_, _ = call(p)
	}
	served := a.Served(iproto.IPROTO_CALL)
	time.Sleep(100 * time.Millisecond)
	for range 20 {
		name, err := call(p)
		require.NoError(t, err)
		assert.Equal(t, "b", name)
	}
	assert.True(t, fenced(p), "probes extend the fence")
	assert.Greater(t, a.Served(iproto.IPROTO_CALL), served+1, "only probes reach a")

	a.SetResult("a")
	require.Eventually(t, func() bool { return !fenced(p) },
		5*time.Second, time.Millisecond)
	seen := map[string]bool{}
	for range 4 {
		name, err := call(p)
		require.NoError(t, err)
		seen[name] = true
	}
	assert.Equal(t, map[string]bool{"a": true, "b": true}, seen)
}

// A fence lasts while the connection does.
func TestFence_ClearedOnReconnect(t *testing.T) {
	a := pooltest.NewInstance("a")
	a.SetResult("a")
	opts := fenceOpts(time.Hour)
	opts.Reconnect = pool.ExponentialBackoff{Min: 10 * time.Millisecond, Max: 20 * time.Millisecond}
	p := newFencePool(t, opts, a)

	setPassive(a)
	_, err := call(p)
	require.True(t, isPassive(err), err)
	require.True(t, fenced(p))

	a.Down()
	require.Eventually(t, func() bool {
		st, _ := p.Instance("a")
		return st.Health == pool.HealthDown
	}, 5*time.Second, time.Millisecond)
	assert.False(t, fenced(p))

	a.SetResult("a")
	a.Up()
	require.NoError(t, p.WaitReady(fenceCtx(t), pool.ModeRO))
	assert.False(t, fenced(p))
}

// Without IsFenced the errors do not fence.
func TestFence_Off(t *testing.T) {
	a := pooltest.NewInstance("a")
	p := newFencePool(t, pool.Opts[struct{}]{}, a)

	setPassive(a)
	for range 3 {
		_, err := call(p)
		require.True(t, isPassive(err), err)
	}
	assert.False(t, fenced(p))
}

// msgLog is a slog.Handler that keeps the levels and messages of records.
type msgLog struct {
	mu   sync.Mutex
	msgs []string
}

func (l *msgLog) Enabled(context.Context, slog.Level) bool { return true }

func (l *msgLog) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	l.msgs = append(l.msgs, r.Level.String()+" "+r.Message)
	l.mu.Unlock()
	return nil
}

func (l *msgLog) WithAttrs([]slog.Attr) slog.Handler { return l }

func (l *msgLog) WithGroup(string) slog.Handler { return l }

// fenceMsgs returns the records about fencing.
func (l *msgLog) fenceMsgs() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, m := range l.msgs {
		if strings.Contains(m, "fence") {
			out = append(out, m)
		}
	}
	return out
}

// A series of fencings is logged as a warning once, when it starts, and as
// an info when the instance serves requests again.
func TestFence_Logs(t *testing.T) {
	a := pooltest.NewInstance("a")
	a.SetResult("a")
	logs := &msgLog{}
	opts := fenceOpts(10 * time.Millisecond)
	opts.Logger = slog.New(logs)
	p := newFencePool(t, opts, a)

	setPassive(a)
	for range 2 {
		require.Eventually(t, func() bool { return !fenced(p) },
			5*time.Second, time.Millisecond)
		_, err := call(p)
		require.True(t, isPassive(err), err)
	}
	a.SetResult("a")
	require.Eventually(t, func() bool { return !fenced(p) },
		5*time.Second, time.Millisecond)
	_, err := call(p)
	require.NoError(t, err)

	assert.Equal(t, []string{
		"WARN " + pool.LogMsgInstanceFenced,
		"DEBUG " + pool.LogMsgInstanceFenceExpired,
		"DEBUG " + pool.LogMsgInstanceStillFenced,
		"DEBUG " + pool.LogMsgInstanceFenceExpired,
		"INFO " + pool.LogMsgInstanceUnfenced,
	}, logs.fenceMsgs())
}

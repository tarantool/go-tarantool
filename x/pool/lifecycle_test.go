package pool

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
)

func TestPool_DeactivateActivate(t *testing.T) {
	p, d := newTestPool(t, "a", "b")
	d.open()
	require.NoError(t, p.WaitFor(waitCtx(t), AllSettled[zone]))

	require.NoError(t, p.Deactivate(waitCtx(t)))
	assert.Equal(t, 2, p.Summary().Parked)

	_, err := p.Do(tarantool.NewPingRequest(), ModeAny).Get()
	require.ErrorIs(t, err, ErrDeactivated)
	assert.False(t, p.IsReady(ModeAny))

	// Nothing is ready, so Activate waits for a master until the deadline,
	// but the pool is resumed and connects again.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, p.Activate(ctx), context.DeadlineExceeded)
	require.NoError(t, p.WaitFor(waitCtx(t), AllSettled[zone]))
	assert.Equal(t, 0, p.Summary().Parked)

	_, err = p.Do(tarantool.NewPingRequest(), ModeAny).Get()
	require.ErrorIs(t, err, ErrNoInstance)
}

func TestPool_Close(t *testing.T) {
	p, d := newTestPool(t, "a")

	done := make(chan error, 1)
	go func() {
		done <- p.WaitFor(context.Background(), AllReady[zone])
	}()

	require.NoError(t, p.Close())
	require.NoError(t, p.Close(), "Close is idempotent")
	d.open()

	select {
	case err := <-done:
		require.ErrorIs(t, err, ErrClosed)
	case <-time.After(time.Second):
		t.Fatal("WaitFor is not interrupted by Close")
	}

	_, err := p.Do(tarantool.NewPingRequest(), ModeAny).Get()
	require.ErrorIs(t, err, ErrClosed)
	require.ErrorIs(t, p.Add(Instance[zone]{Name: "b", Dialer: d}), ErrClosed)
	require.ErrorIs(t, p.Activate(context.Background()), ErrClosed)
}

func TestPool_Shutdown(t *testing.T) {
	p, d := newTestPool(t, "a")
	d.open()
	require.NoError(t, p.Shutdown(waitCtx(t)))

	_, err := p.Do(tarantool.NewPingRequest(), ModeAny).Get()
	require.ErrorIs(t, err, ErrClosed)
}

// Close is immediate even when an endpoint is stuck closing its
// connection gracefully after Deactivate.
func TestPool_CloseForcesGracefulClose(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster})
	p := newSilentPool(t, d, Opts[zone]{}, "a")

	fut := p.Do(tarantool.NewPingRequest(), ModeRW) // Never answered.
	require.NoError(t, p.Deactivate(waitCtx(t)))

	start := time.Now()
	require.NoError(t, p.Close())
	assert.Less(t, time.Since(start), time.Second)

	_, err := fut.Get()
	require.Error(t, err)
}

// Shutdown forces a removed endpoint that is still closing its
// connection gracefully.
func TestPool_ShutdownForcesRemovedInstance(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster})
	p := newSilentPool(t, d, Opts[zone]{}, "a")

	_ = p.Do(tarantool.NewPingRequest(), ModeRW) // Never answered.

	removed := make(chan error, 1)
	go func() { removed <- p.Remove(context.Background(), "a") }()
	require.Eventually(t, func() bool {
		_, ok := p.Instance("a")
		return !ok
	}, time.Second, 10*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	require.ErrorIs(t, p.Shutdown(ctx), context.DeadlineExceeded)
	assert.Less(t, time.Since(start), time.Second)

	select {
	case err := <-removed:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Remove is still waiting")
	}
}

// stopDuringRoleCheck starts a role check of "a", holds it, and calls stop while
// a request is in flight. With a graceful close stop waits for the request,
// which a silent connection never answers, until its deadline.
func stopDuringRoleCheck(t *testing.T, stop func(p *Pool[zone], ctx context.Context) error) {
	t.Helper()

	d := newScriptedDetector(map[string]Role{"a": RoleMaster})
	p := newSilentPool(t, d, Opts[zone]{}, "a")

	_ = p.Do(tarantool.NewPingRequest(), ModeRW) // Never answered.
	_ = d.holdNext("a")
	require.NoError(t, p.Refresh("a"))
	select {
	case <-d.started:
	case <-time.After(time.Second):
		t.Fatal("the check has not started")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := stop(p, ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded,
		"the connection is closed at once instead of gracefully")
	assert.GreaterOrEqual(t, time.Since(start), 250*time.Millisecond)
}

// Remove during a role check closes the connection gracefully.
func TestPool_RemoveDuringRoleCheckIsGraceful(t *testing.T) {
	stopDuringRoleCheck(t, func(p *Pool[zone], ctx context.Context) error {
		return p.Remove(ctx, "a")
	})
}

// Shutdown during a role check closes the connection gracefully.
func TestPool_ShutdownDuringRoleCheckIsGraceful(t *testing.T) {
	stopDuringRoleCheck(t, func(p *Pool[zone], ctx context.Context) error {
		return p.Shutdown(ctx)
	})
}

package pool

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A target acquired before a switch is not parked while it is in
// use, even after DrainTimeout; the next target is published after
// DrainTimeout.
func TestSwitch_ParksAfterLastRelease(t *testing.T) {
	src := NewManualSource("a")
	s, targets := newTestSwitch(t, src, SwitchOpts[*fakeTarget]{DrainTimeout: 50 * time.Millisecond},
		"a", "b")
	_, err := s.WaitActive(waitCtx(t))
	require.NoError(t, err)

	_, _, release, err := s.Acquire(waitCtx(t))
	require.NoError(t, err)

	src.Set("b")
	require.Eventually(t, func() bool {
		name, ok := s.Active()
		return ok && name == "b"
	}, time.Second, 10*time.Millisecond, "b is published after DrainTimeout")
	assert.Never(t, func() bool { return !targets["a"].isActive() }, 100*time.Millisecond,
		10*time.Millisecond, "a is parked while in use")

	release()
	assert.Eventually(t, func() bool { return !targets["a"].isActive() }, time.Second,
		10*time.Millisecond, "a is not parked after the last release")
}

// A lease of an earlier generation keeps the target from being
// parked after the target has been active again.
func TestSwitch_LeaseOfEarlierGeneration(t *testing.T) {
	src := NewManualSource("a")
	s, targets := newTestSwitch(t, src, SwitchOpts[*fakeTarget]{DrainTimeout: 20 * time.Millisecond},
		"a", "b")
	waitActiveName(t, s, "a")

	_, _, release, err := s.Acquire(waitCtx(t)) // The lease of the first a.
	require.NoError(t, err)

	for _, name := range []string{"b", "a", "b"} {
		src.Set(name)
		waitActiveName(t, s, name)
	}
	assert.Never(t, func() bool { return !targets["a"].isActive() }, 100*time.Millisecond,
		10*time.Millisecond, "a is parked while the first lease is held")

	release()
	assert.Eventually(t, func() bool { return !targets["a"].isActive() }, time.Second,
		10*time.Millisecond, "a is not parked after the last release")
}

// deactivateBarrier blocks in Deactivate before it parks the target.
type deactivateBarrier struct {
	fakeTarget

	entered chan struct{}
	release chan struct{}
}

func (d *deactivateBarrier) Deactivate(ctx context.Context) error {
	select {
	case d.entered <- struct{}{}:
	default:
	}
	<-d.release
	return d.fakeTarget.Deactivate(ctx)
}

// A late parking of a target does not park it after it has been
// activated and published again.
func TestSwitch_LateParkingSparesActiveTarget(t *testing.T) {
	src := NewManualSource("a")
	a := &deactivateBarrier{
		fakeTarget: fakeTarget{name: "a"},
		entered:    make(chan struct{}, 1),
		release:    make(chan struct{}),
	}
	b := &fakeTarget{name: "b"}
	s, err := NewSwitch(map[string]Switchable{"a": a, "b": b}, src,
		SwitchOpts[Switchable]{DrainTimeout: 20 * time.Millisecond})
	require.NoError(t, err)
	defer func() {
		select {
		case <-a.release:
		default:
			close(a.release)
		}
		_ = s.Close()
	}()

	name, err := s.WaitActive(waitCtx(t))
	require.NoError(t, err)
	require.Equal(t, "a", name)

	_, _, release, err := s.Acquire(waitCtx(t))
	require.NoError(t, err)
	src.Set("b")
	require.Eventually(t, func() bool {
		name, ok := s.Active()
		return ok && name == "b"
	}, 2*time.Second, 5*time.Millisecond)

	release() // The parking of a starts and blocks in Deactivate.
	select {
	case <-a.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("a is not being parked")
	}
	src.Set("a")
	close(a.release)

	require.Eventually(t, func() bool {
		name, ok := s.Active()
		return ok && name == "a"
	}, 2*time.Second, 5*time.Millisecond)
	assert.Never(t, func() bool { return !a.isActive() }, 200*time.Millisecond,
		10*time.Millisecond, "the active a is parked")
}

// A failed parking is not taken for a parking; the target is
// parked later, also after the source moves on.
func TestSwitch_FailedParkingIsRetried(t *testing.T) {
	src := NewManualSource("a")
	targets := map[string]*fakeTarget{
		"a": {name: "a"},
		"b": {name: "b", active: true, failDeactivate: 1},
		"c": {name: "c"},
	}
	s, err := NewSwitch(targets, src, SwitchOpts[*fakeTarget]{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	waitActiveName(t, s, "a")

	src.Set("c")
	waitActiveName(t, s, "c")
	assert.Eventually(t, func() bool { return !targets["b"].isActive() }, 3*time.Second,
		10*time.Millisecond, "b keeps working after its parking failed")
}

// An activation that changes the target and fails resets the
// parking, so the target is parked when another one becomes active.
func TestSwitch_FailedActivationResetsParking(t *testing.T) {
	src := NewManualSource("a")
	targets := map[string]*fakeTarget{
		"a": {name: "a"},
		"b": {name: "b", failAfterChange: 1},
		"c": {name: "c"},
	}
	s, err := NewSwitch(targets, src, SwitchOpts[*fakeTarget]{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	waitActiveName(t, s, "a")
	assert.Eventually(t, func() bool { return targets["b"].deactivations() == 1 }, time.Second,
		10*time.Millisecond)

	src.Set("b")
	assert.Eventually(t, targets["b"].isActive, time.Second, 5*time.Millisecond,
		"the failed activation has not changed b")

	src.Set("c")
	waitActiveName(t, s, "c")
	assert.Eventually(t, func() bool { return !targets["b"].isActive() }, 3*time.Second,
		10*time.Millisecond, "b keeps working after its failed activation")
}

func newFailingParkSwitch(t *testing.T) (*Switch[*fakeTarget], map[string]*fakeTarget) {
	t.Helper()
	targets := map[string]*fakeTarget{
		"a": {name: "a"},
		"b": {name: "b", active: true, failDeactivate: 1},
	}
	s, err := NewSwitch(targets, NewManualSource("a"), SwitchOpts[*fakeTarget]{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	waitActiveName(t, s, "a")
	require.Eventually(t, func() bool { return targets["b"].deactivateAttempts() == 1 },
		time.Second, time.Millisecond, "the first parking of b is not attempted")
	return s, targets
}

// Without any events a failed parking is retried after the delay.
func TestSwitch_ParkingRetriedWithoutTraffic(t *testing.T) {
	_, targets := newFailingParkSwitch(t)
	assert.Eventually(t, func() bool { return !targets["b"].isActive() }, 3*time.Second,
		10*time.Millisecond, "the failed parking is not retried")
	assert.Equal(t, 2, targets["b"].deactivateAttempts())
}

// Releases of the active target wake the coordinator, but they do not bring
// the retry of a failed parking forward.
func TestSwitch_ReleaseDoesNotBringParkingRetryForward(t *testing.T) {
	s, targets := newFailingParkSwitch(t)

	for range 30 {
		require.NoError(t, s.Do(waitCtx(t), func(string, *fakeTarget) error { return nil }))
		time.Sleep(10 * time.Millisecond)
	}
	assert.Equal(t, 1, targets["b"].deactivateAttempts(),
		"releases of a bring the retry of b forward")

	assert.Eventually(t, func() bool { return !targets["b"].isActive() }, 3*time.Second,
		10*time.Millisecond)
}

// The retry delay of a failed parking is counted from the end of the failed
// Deactivate, not from the start of the parking pass: a Deactivate that
// waits for its whole DrainTimeout must not be repeated at once.
func TestSwitch_ParkingRetryDelayCountsFromFailure(t *testing.T) {
	targets := map[string]*fakeTarget{
		"a": {name: "a"},
		"b": {name: "b", active: true, blockDeactivate: 1},
	}
	s, err := NewSwitch(targets, NewManualSource("a"),
		SwitchOpts[*fakeTarget]{DrainTimeout: switchRetryDelay + 50*time.Millisecond})
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	var gap time.Duration
	require.Eventually(t, func() bool {
		var ok bool
		gap, ok = targets["b"].retryGap()
		return ok
	}, 5*time.Second, 10*time.Millisecond, "the parking of b is not retried")
	assert.GreaterOrEqual(t, gap, switchRetryDelay-50*time.Millisecond,
		"the retry starts %s after the failure", gap)
}

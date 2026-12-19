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
)

// testSource is an ActiveSource whose updates a test delivers synchronously.
type testSource struct {
	mu     sync.Mutex
	update func(string, bool)
	ready  chan struct{}
}

func newTestSource() *testSource { return &testSource{ready: make(chan struct{})} }

func (s *testSource) Watch(ctx context.Context, update func(string, bool)) error {
	s.mu.Lock()
	s.update = update
	s.mu.Unlock()
	close(s.ready)
	<-ctx.Done()
	return ctx.Err()
}

func (s *testSource) Recheck() {}

func (s *testSource) set(name string) {
	<-s.ready
	s.mu.Lock()
	update := s.update
	s.mu.Unlock()
	update(name, name != "")
}

// barrierTarget blocks in Activate until released.
type barrierTarget struct {
	fakeTarget

	entered chan struct{}
	release chan struct{}
}

func (b *barrierTarget) Activate(ctx context.Context) error {
	close(b.entered)
	<-b.release
	return b.fakeTarget.Activate(ctx)
}

// A target whose activation was superseded by the source is never
// published.
func TestSwitch_DropsSupersededTarget(t *testing.T) {
	src := newTestSource()
	b := &barrierTarget{
		fakeTarget: fakeTarget{name: "b"},
		entered:    make(chan struct{}),
		release:    make(chan struct{}),
	}
	c := &fakeTarget{name: "c"}
	s, err := NewSwitch(map[string]Switchable{"b": b, "c": c}, src, SwitchOpts[Switchable]{})
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	var mu sync.Mutex
	var seenB bool
	cancel := s.Subscribe(func(ev SwitchEvent) {
		if ev.To == "b" {
			mu.Lock()
			seenB = true
			mu.Unlock()
		}
	})
	defer cancel()

	src.set("b")
	<-b.entered
	src.set("c") // Delivered while b is being activated.
	close(b.release)

	name, err := s.WaitActive(waitCtx(t))
	require.NoError(t, err)
	assert.Equal(t, "c", name)

	mu.Lock()
	assert.False(t, seenB, "the superseded target is published")
	mu.Unlock()
	assert.Eventually(t, func() bool { return !b.isActive() }, time.Second,
		10*time.Millisecond, "the superseded target is not parked")
}

// After Close the switch does not hand out targets.
func TestSwitch_Closed(t *testing.T) {
	src := NewManualSource("a")
	s, _ := newTestSwitch(t, src, SwitchOpts[*fakeTarget]{}, "a")
	_, err := s.WaitActive(waitCtx(t))
	require.NoError(t, err)

	require.NoError(t, s.Close())
	name, _, _, err := s.Acquire(context.Background())
	require.ErrorIs(t, err, ErrClosed)
	assert.Empty(t, name)
	require.ErrorIs(t, s.Do(context.Background(), func(string, *fakeTarget) error { return nil }),
		ErrClosed)
	_, err = s.WaitActive(context.Background())
	require.ErrorIs(t, err, ErrClosed)
}

func waitActiveName(t *testing.T, s *Switch[*fakeTarget], name string) {
	t.Helper()
	require.Eventually(t, func() bool {
		active, ok := s.Active()
		return ok && active == name
	}, 2*time.Second, 5*time.Millisecond, "%s is not active", name)
}

type fakeTarget struct {
	name string

	mu          sync.Mutex
	active      bool
	activated   int
	deactivated int
	// failNext fails the next activations without a change.
	failNext int
	// failAfterChange fails the next activations after the target is
	// changed, like Pool.Activate that starts connecting and then does not
	// get a master in time.
	failAfterChange int
	// failDeactivate fails the next deactivations without a change.
	failDeactivate int
	// deactivateCalls counts all Deactivate calls, failed ones included.
	deactivateCalls int
	// blockDeactivate makes the next deactivations wait for the context
	// and fail with its error.
	blockDeactivate int
	// deactivateStarts and deactivateEnds are the times of the calls.
	deactivateStarts, deactivateEnds []time.Time
}

func (f *fakeTarget) Activate(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failNext > 0 {
		f.failNext--
		return errors.New("activation failed")
	}
	f.active = true
	if f.failAfterChange > 0 {
		f.failAfterChange--
		return errors.New("activation failed after the change")
	}
	f.activated++
	return nil
}

func (f *fakeTarget) Deactivate(ctx context.Context) error {
	f.mu.Lock()
	f.deactivateCalls++
	f.deactivateStarts = append(f.deactivateStarts, time.Now())
	if f.blockDeactivate > 0 {
		f.blockDeactivate--
		f.mu.Unlock()
		<-ctx.Done()
		f.mu.Lock()
		f.deactivateEnds = append(f.deactivateEnds, time.Now())
		f.mu.Unlock()
		return ctx.Err()
	}
	defer f.mu.Unlock()
	defer func() { f.deactivateEnds = append(f.deactivateEnds, time.Now()) }()
	if f.failDeactivate > 0 {
		f.failDeactivate--
		return errors.New("deactivation failed")
	}
	f.active = false
	f.deactivated++
	return nil
}

func (f *fakeTarget) isActive() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.active
}

// retryGap returns the time between the end of the first Deactivate call and
// the start of the second one.
func (f *fakeTarget) retryGap() (time.Duration, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.deactivateEnds) < 1 || len(f.deactivateStarts) < 2 {
		return 0, false
	}
	return f.deactivateStarts[1].Sub(f.deactivateEnds[0]), true
}

func (f *fakeTarget) deactivateAttempts() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deactivateCalls
}

func (f *fakeTarget) deactivations() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deactivated
}

func newTestSwitch(t *testing.T, src ActiveSource, opts SwitchOpts[*fakeTarget],
	names ...string) (*Switch[*fakeTarget], map[string]*fakeTarget) {
	t.Helper()

	targets := map[string]*fakeTarget{}
	for _, name := range names {
		targets[name] = &fakeTarget{name: name}
	}
	s, err := NewSwitch(targets, src, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s, targets
}

func TestSwitch_FollowsSource(t *testing.T) {
	src := NewManualSource("dc1")
	s, targets := newTestSwitch(t, src, SwitchOpts[*fakeTarget]{}, "dc1", "dc2")

	var events []SwitchEvent
	var mu sync.Mutex
	cancel := s.Subscribe(func(ev SwitchEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	})
	defer cancel()

	name, err := s.WaitActive(waitCtx(t))
	require.NoError(t, err)
	assert.Equal(t, "dc1", name)
	assert.True(t, targets["dc1"].isActive())
	assert.Eventually(t, func() bool { return targets["dc2"].deactivations() == 1 },
		time.Second, 10*time.Millisecond, "passive targets are parked")

	err = s.Do(waitCtx(t), func(name string, target *fakeTarget) error {
		assert.Equal(t, "dc1", name)
		assert.Same(t, targets["dc1"], target)
		return nil
	})
	require.NoError(t, err)

	src.Set("dc2")
	assert.Eventually(t, func() bool {
		active, ok := s.Active()
		return ok && active == "dc2"
	}, time.Second, 10*time.Millisecond)
	assert.True(t, targets["dc2"].isActive())
	assert.Eventually(t, func() bool { return !targets["dc1"].isActive() },
		time.Second, 10*time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	assert.Contains(t, events, SwitchEvent{From: "dc1", To: ""})
	assert.Contains(t, events, SwitchEvent{From: "", To: "dc2"})
}

func TestSwitch_NoActive(t *testing.T) {
	src := NewManualSource("")
	s, _ := newTestSwitch(t, src, SwitchOpts[*fakeTarget]{}, "dc1")

	name, _, _, err := s.Acquire(context.Background())
	assert.Empty(t, name)
	require.ErrorIs(t, err, ErrNoActiveCluster)

	err = s.Do(context.Background(), func(string, *fakeTarget) error { return nil })
	require.ErrorIs(t, err, ErrNoActiveCluster)

	_, ok := s.Active()
	assert.False(t, ok)
}

func TestSwitch_WaitForActive(t *testing.T) {
	src := NewManualSource("")
	s, _ := newTestSwitch(t, src, SwitchOpts[*fakeTarget]{WaitForActive: true}, "dc1")

	got := make(chan string, 1)
	go func() {
		name, _, release, err := s.Acquire(waitCtx(t))
		if err == nil {
			release()
		}
		got <- name
	}()

	select {
	case <-got:
		t.Fatal("Acquire must wait for an active target")
	case <-time.After(50 * time.Millisecond):
	}

	src.Set("dc1")
	select {
	case name := <-got:
		assert.Equal(t, "dc1", name)
	case <-time.After(time.Second):
		t.Fatal("Acquire is not woken up")
	}
}

func TestSwitch_DrainsBeforeDeactivation(t *testing.T) {
	src := NewManualSource("dc1")
	s, targets := newTestSwitch(t, src, SwitchOpts[*fakeTarget]{}, "dc1", "dc2")

	_, err := s.WaitActive(waitCtx(t))
	require.NoError(t, err)

	_, _, release, err := s.Acquire(waitCtx(t))
	require.NoError(t, err)

	src.Set("dc2")
	time.Sleep(100 * time.Millisecond)

	assert.True(t, targets["dc1"].isActive(), "dc1 is in use and must not be parked yet")
	active, ok := s.Active()
	assert.False(t, ok && active == "dc2", "dc2 waits for draining of dc1")

	release()
	release() // Release is idempotent.

	assert.Eventually(t, func() bool {
		active, ok := s.Active()
		return ok && active == "dc2" && !targets["dc1"].isActive()
	}, time.Second, 10*time.Millisecond)
}

func TestSwitch_RetriesActivation(t *testing.T) {
	src := NewManualSource("")
	targets := map[string]*fakeTarget{"dc1": {name: "dc1", failNext: 1}}
	s, err := NewSwitch(targets, src, SwitchOpts[*fakeTarget]{})
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	var failed atomic.Bool
	cancel := s.Subscribe(func(ev SwitchEvent) {
		if ev.Err != nil {
			failed.Store(true)
		}
	})
	defer cancel()

	src.Set("dc1")
	name, err := s.WaitActive(waitCtx(t))
	require.NoError(t, err)
	assert.Equal(t, "dc1", name)
	assert.True(t, failed.Load(), "the failed activation is reported")
}

func TestSwitch_UnknownTarget(t *testing.T) {
	src := NewManualSource("dc1")
	s, _ := newTestSwitch(t, src, SwitchOpts[*fakeTarget]{}, "dc1")
	_, err := s.WaitActive(waitCtx(t))
	require.NoError(t, err)

	src.Set("nope")
	assert.Eventually(t, func() bool {
		_, ok := s.Active()
		return !ok
	}, time.Second, 10*time.Millisecond)
}

// signalSource is a manual source that recognizes switch signals.
type signalSource struct {
	*ManualSource

	rechecks atomic.Int32
}

var errPassive = errors.New("DML is blocked, cluster is passive")

func (s *signalSource) IsSwitchSignal(err error) bool { return errors.Is(err, errPassive) }

func (s *signalSource) Recheck() { s.rechecks.Add(1) }

func TestSwitch_SignalTriggersRecheck(t *testing.T) {
	src := &signalSource{ManualSource: NewManualSource("dc1")}
	s, _ := newTestSwitch(t, src, SwitchOpts[*fakeTarget]{}, "dc1")
	_, err := s.WaitActive(waitCtx(t))
	require.NoError(t, err)

	err = s.Do(waitCtx(t), func(string, *fakeTarget) error { return errors.New("other") })
	require.Error(t, err)
	assert.Equal(t, int32(0), src.rechecks.Load())

	err = s.Do(waitCtx(t), func(string, *fakeTarget) error { return errPassive })
	require.ErrorIs(t, err, errPassive)
	assert.Equal(t, int32(1), src.rechecks.Load())
}

func TestSwitch_Validation(t *testing.T) {
	_, err := NewSwitch(map[string]*fakeTarget{}, NewManualSource(""), SwitchOpts[*fakeTarget]{})
	require.Error(t, err)
	_, err = NewSwitch(map[string]*fakeTarget{"a": {}}, nil, SwitchOpts[*fakeTarget]{})
	require.Error(t, err)
}

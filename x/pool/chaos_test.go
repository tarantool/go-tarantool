package pool

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
)

const chaosDuration = 2 * time.Second

// TestPool_Chaos changes the composition, roles and state of a pool at
// random while other goroutines use it. It checks that nothing deadlocks,
// races or leaks, and that the pool closes promptly afterwards.
func TestPool_Chaos(t *testing.T) {
	if testing.Short() {
		t.Skip("a long test")
	}
	baseline := runtime.NumGoroutine()

	names := []string{"a", "b", "c", "d", "e", "f"}
	roles := map[string]Role{}
	for i, name := range names {
		roles[name] = RoleReplica
		if i == 0 {
			roles[name] = RoleMaster
		}
	}
	d := newScriptedDetector(roles)

	var insts []Instance[zone]
	for _, name := range names {
		insts = append(insts, silentInstance(name))
	}
	p, err := New(Opts[zone]{
		Detector:        d,
		CheckInterval:   20 * time.Millisecond,
		CheckTimeout:    50 * time.Millisecond,
		ConnectTimeout:  200 * time.Millisecond,
		Reconnect:       ExponentialBackoff{Min: 5 * time.Millisecond, Max: 20 * time.Millisecond},
		MultipleMasters: MultiMasterReject,
	}, insts...)
	require.NoError(t, err)

	ctx, stop := context.WithTimeout(context.Background(), chaosDuration)
	defer stop()

	var wg sync.WaitGroup
	var ops atomic.Int64
	run := func(f func(r *rand.Rand)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
			for ctx.Err() == nil {
				f(r)
				ops.Add(1)
			}
		}()
	}
	short := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 50*time.Millisecond)
	}
	pick := func(r *rand.Rand) string { return names[r.IntN(len(names))] }

	// Churn: roles, composition, metadata, parking and watchers.
	run(func(r *rand.Rand) {
		role := RoleReplica
		if r.IntN(3) == 0 {
			role = RoleMaster
		}
		d.tryPush(pick(r), role)
	})
	run(func(r *rand.Rand) {
		name := pick(r)
		switch r.IntN(4) {
		case 0:
			c, cancel := short()
			_ = p.Remove(c, name)
			cancel()
			_ = p.Add(silentInstance(name))
		case 1:
			_ = p.UpdateMeta(name, zone{DC: fmt.Sprint(r.IntN(3))})
		case 2:
			_ = p.Refresh(name)
		case 3:
			w, err := p.NewWatcher("key", func(tarantool.WatchEvent) {}, Mode(r.IntN(5)))
			if err == nil {
				time.Sleep(time.Millisecond)
				w.Unregister()
			}
		}
	})
	run(func(r *rand.Rand) {
		time.Sleep(time.Duration(r.IntN(50)) * time.Millisecond)
		c, cancel := short()
		_ = p.Deactivate(c)
		cancel()
		c, cancel = short()
		_ = p.Activate(c)
		cancel()
	})

	// Users: requests, plans, state and waits.
	for range 4 {
		run(func(r *rand.Rand) {
			mode := Mode(r.IntN(5))
			switch r.IntN(6) {
			case 0:
				c, cancel := short()
				fut := p.Do(tarantool.NewPingRequest().Context(c), mode)
				_, _ = fut.Get()
				cancel()
			case 1:
				if plan, err := p.Plan(Route{Mode: mode}); err == nil {
					for a := range plan {
						_ = a.Name
					}
				}
			case 2:
				_ = p.Summary()
				for st := range p.Instances() {
					_ = st.InFlight
				}
			case 3:
				_ = p.IsReady(mode)
			case 4:
				c, cancel := short()
				_ = p.WaitReady(c, mode)
				cancel()
			case 5:
				if s, err := p.NewStream(Route{Mode: mode}); err == nil {
					_ = s
				}
			}
		})
	}

	wg.Wait()
	t.Logf("%d operations", ops.Load())

	closed := make(chan error, 1)
	go func() { closed <- p.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Close hangs after the chaos")
	}

	_, err = p.Do(tarantool.NewPingRequest(), ModeAny).Get()
	require.ErrorIs(t, err, ErrClosed)
	assert.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+5 },
		5*time.Second, 50*time.Millisecond, "goroutines leak: %d, baseline %d",
		runtime.NumGoroutine(), baseline)
}

// TestSwitch_Chaos switches the active target at random, with failing
// activations and parkings, while calls use the switch. A target handed to a
// call is always active, and the switch settles on the last target the
// source reports.
func TestSwitch_Chaos(t *testing.T) {
	if testing.Short() {
		t.Skip("a long test")
	}
	baseline := runtime.NumGoroutine()

	names := []string{"a", "b", "c"}
	targets := map[string]*fakeTarget{}
	for _, name := range names {
		targets[name] = &fakeTarget{name: name}
	}
	src := NewManualSource("a")
	s, err := NewSwitch(targets, src, SwitchOpts[*fakeTarget]{
		DrainTimeout: 20 * time.Millisecond,
	})
	require.NoError(t, err)

	ctx, stop := context.WithTimeout(context.Background(), chaosDuration)
	defer stop()

	var wg sync.WaitGroup
	var calls, inactive atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		r := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
		for ctx.Err() == nil {
			target := targets[names[r.IntN(len(names))]]
			target.mu.Lock()
			switch r.IntN(4) {
			case 0:
				target.failNext++
			case 1:
				target.failAfterChange++
			case 2:
				target.failDeactivate++
			}
			target.mu.Unlock()

			if r.IntN(5) == 0 {
				src.Set("")
			} else {
				src.Set(names[r.IntN(len(names))])
			}
			time.Sleep(time.Duration(r.IntN(10)) * time.Millisecond)
		}
	}()
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				c, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
				_ = s.Do(c, func(_ string, target *fakeTarget) error {
					calls.Add(1)
					if !target.isActive() {
						inactive.Add(1)
					}
					time.Sleep(time.Millisecond)
					if !target.isActive() {
						inactive.Add(1)
					}
					return nil
				})
				cancel()
			}
		}()
	}
	wg.Wait()
	t.Logf("%d calls", calls.Load())
	assert.Zero(t, inactive.Load(), "a call got a parked target")

	// The switch settles on the last target.
	for _, target := range targets {
		target.mu.Lock()
		target.failNext, target.failAfterChange, target.failDeactivate = 0, 0, 0
		target.mu.Unlock()
	}
	src.Set("b")
	waitActiveName(t, s, "b")
	assert.Eventually(t, func() bool {
		return targets["b"].isActive() && !targets["a"].isActive() && !targets["c"].isActive()
	}, 5*time.Second, 10*time.Millisecond, "the switch has not settled")

	require.NoError(t, s.Close())
	assert.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+2 },
		5*time.Second, 50*time.Millisecond, "goroutines leak: %d, baseline %d",
		runtime.NumGoroutine(), baseline)
}

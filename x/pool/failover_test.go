package pool_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

// fencedCluster is a cluster of a master and two replicas whose instances
// answer calls with the cluster name.
type fencedCluster struct {
	insts []*pooltest.Instance
	pool  *pool.Pool[struct{}]
}

// setPassive makes every instance of the cluster reject calls.
func (c fencedCluster) setPassive() {
	for _, inst := range c.insts {
		setPassive(inst)
	}
}

// setActive makes every instance of the cluster serve calls.
func (c fencedCluster) setActive(name string) {
	for _, inst := range c.insts {
		inst.SetResult(name)
	}
}

// failoverSetup is a GeoPool over two fenced clusters with a FailoverSource.
type failoverSetup struct {
	geo      *pool.GeoPool[struct{}]
	src      *pool.FailoverSource[struct{}]
	clusters map[string]fencedCluster
}

func newFailoverSetup(t *testing.T, poolOpts pool.Opts[struct{}],
	opts pool.FailoverOpts) failoverSetup {
	t.Helper()
	clusters := map[string]fencedCluster{}
	pools := map[string]*pool.Pool[struct{}]{}
	for _, name := range []string{"dc1", "dc2"} {
		c := fencedCluster{insts: []*pooltest.Instance{
			pooltest.NewInstance(name + "-a"),
			pooltest.NewInstance(name + "-b"),
			pooltest.NewInstance(name + "-c"),
		}}
		c.setActive(name)
		c.insts[1].SetReadOnly(true)
		c.insts[2].SetReadOnly(true)
		members := make([]pool.Instance[struct{}], 0, len(c.insts))
		for _, inst := range c.insts {
			members = append(members,
				pool.Instance[struct{}]{Name: inst.Name(), Dialer: inst.Dialer()})
		}
		p, err := pool.New(poolOpts, members...)
		require.NoError(t, err)
		t.Cleanup(func() { _ = p.Close() })
		c.pool = p
		clusters[name] = c
		pools[name] = p
	}

	src, err := pool.NewFailoverSource(pools, []string{"dc1", "dc2"}, "dc1", opts)
	require.NoError(t, err)
	geo, err := pool.NewGeoPool(pools, src,
		pool.SwitchOpts[*pool.Pool[struct{}]]{WaitForActive: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = geo.Close() })
	_, err = geo.Switch().WaitActive(geoCtx(t))
	require.NoError(t, err)
	require.NoError(t, clusters["dc1"].pool.WaitFor(geoCtx(t), pool.AllReady[struct{}]))
	return failoverSetup{geo: geo, src: src, clusters: clusters}
}

// geoCall sends a call to any instance of the active cluster and returns
// the name of the cluster that served it, or the error.
func (s failoverSetup) geoCall(t *testing.T) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var res []string
	err := s.geo.Do(tarantool.NewCallRequest("f").Context(ctx), pool.ModeAny).GetTyped(&res)
	if err != nil {
		return "", err
	}
	return res[0], nil
}

// callUntil calls until a call is served by the cluster and returns the
// number of the calls rejected by a passive instance. A call may also find
// no instance that is not fenced: the source has left the cluster, but the
// switch has not stopped handing it out yet.
func (s failoverSetup) callUntil(t *testing.T, cluster string) int {
	t.Helper()
	failed := 0
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		name, err := s.geoCall(t)
		switch {
		case err == nil && name == cluster:
			return failed
		case isPassive(err):
			failed++
		case err != nil:
			require.ErrorIs(t, err, pool.ErrNoInstance)
		}
	}
	t.Fatalf("no call is served by %s", cluster)
	return 0
}

func (s failoverSetup) waitActive(t *testing.T, want string) {
	t.Helper()
	require.Eventually(t, func() bool { return s.src.Active() == want },
		5*time.Second, time.Millisecond, "the active cluster is %q", want)
}

func TestFailoverSource_Validation(t *testing.T) {
	p, err := pool.New(pool.Opts[struct{}]{})
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	pools := map[string]*pool.Pool[struct{}]{"dc1": p, "dc2": p}

	_, err = pool.NewFailoverSource(map[string]*pool.Pool[struct{}]{}, nil, "",
		pool.FailoverOpts{})
	require.Error(t, err, "no pools")
	_, err = pool.NewFailoverSource(pools, []string{"dc1"}, "", pool.FailoverOpts{})
	require.Error(t, err, "the order misses a pool")
	_, err = pool.NewFailoverSource(pools, []string{"dc1", "dc1"}, "", pool.FailoverOpts{})
	require.Error(t, err, "the order repeats a pool")
	_, err = pool.NewFailoverSource(pools, []string{"dc1", "dc3"}, "", pool.FailoverOpts{})
	require.Error(t, err, "the order has an unknown pool")
	_, err = pool.NewFailoverSource(pools, nil, "dc3", pool.FailoverOpts{})
	require.ErrorIs(t, err, pool.ErrUnknownTarget)
	src, err := pool.NewFailoverSource(pools, nil, "dc2", pool.FailoverOpts{})
	require.NoError(t, err)
	assert.Equal(t, "dc2", src.Active())

	pools["dc1"] = nil
	_, err = pool.NewFailoverSource(pools, nil, "dc2", pool.FailoverOpts{})
	require.ErrorIs(t, err, pool.ErrUnknownTarget, "nil standby pool")
}

func TestFailoverSource_Set(t *testing.T) {
	p, err := pool.New(pool.Opts[struct{}]{})
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	src, err := pool.NewFailoverSource(map[string]*pool.Pool[struct{}]{"dc1": p}, nil,
		"dc1", pool.FailoverOpts{})
	require.NoError(t, err)

	require.ErrorIs(t, src.Set("dc2"), pool.ErrUnknownTarget)
	require.Equal(t, "dc1", src.Active())
	require.NoError(t, src.Set(""))
	require.ErrorIs(t, src.Set("dc2"), pool.ErrUnknownTarget)

	// A failed Set must not re-enable automatic failover after Set("").
	ctx, cancel := context.WithCancel(geoCtx(t))
	defer cancel()
	err = src.Watch(ctx, func(name string, ok bool) {
		assert.Empty(t, name)
		assert.False(t, ok)
		cancel()
	})
	require.ErrorIs(t, err, context.Canceled)
}

func TestMostFenced(t *testing.T) {
	assert.False(t, pool.MostFenced(pool.Summary{Ready: 3}))
	assert.False(t, pool.MostFenced(pool.Summary{Ready: 3, Fenced: 1}))
	assert.True(t, pool.MostFenced(pool.Summary{Ready: 3, Fenced: 2}))
	assert.False(t, pool.MostFenced(pool.Summary{Ready: 2, Fenced: 1}))
	assert.True(t, pool.MostFenced(pool.Summary{Ready: 1, Fenced: 1}))
	assert.False(t, pool.MostFenced(pool.Summary{}), "a cluster that is down is not passive")
}

// An instance that has lost its coordinator rejects requests, but its
// cluster is active: the instance is bypassed, and the cluster stays.
func TestFailover_FencedInstanceKeepsCluster(t *testing.T) {
	s := newFailoverSetup(t, fenceOpts(time.Hour), pool.FailoverOpts{})
	setPassive(s.clusters["dc1"].insts[1])

	failed := 0
	for range 20 {
		name, err := s.geoCall(t)
		if err != nil {
			require.True(t, isPassive(err), err)
			failed++
			continue
		}
		assert.Equal(t, "dc1", name)
	}
	assert.Equal(t, 1, failed, "only the call that fences the instance fails")
	assert.Equal(t, 1, s.clusters["dc1"].pool.Summary().Fenced)
	assert.Equal(t, "dc1", s.src.Active())
}

// A cluster that has become passive is left as soon as most of its
// instances are fenced.
func TestFailover_PassiveClusterSwitches(t *testing.T) {
	s := newFailoverSetup(t, fenceOpts(time.Hour), pool.FailoverOpts{})
	s.clusters["dc1"].setPassive()

	// Two of three instances are a majority. The third one may be fenced
	// too while the switch moves to dc2.
	failed := s.callUntil(t, "dc2")
	assert.GreaterOrEqual(t, failed, 2)
	assert.LessOrEqual(t, failed, 3)
	assert.Equal(t, "dc2", s.src.Active())
}

// When the next cluster is passive too, for example in the middle of a
// switchover, none is active instead of bouncing between the clusters.
// Set works at any time.
func TestFailover_AllPassive(t *testing.T) {
	s := newFailoverSetup(t, fenceOpts(time.Hour), pool.FailoverOpts{RetryAfter: time.Hour})
	s.clusters["dc1"].setPassive()
	s.clusters["dc2"].setPassive()

	s.callUntilNone(t)
	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, s.src.Active(), "dc1 is not tried again before RetryAfter")

	// The operator decides, even for a cluster found passive.
	require.NoError(t, s.src.Set("dc1"))
	s.waitActive(t, "dc1")
	_, err := s.geoCall(t)
	require.True(t, isPassive(err), err)
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, "dc1", s.src.Active(), "the choice of the operator is kept for RetryAfter")
}

// callUntilNone calls until no cluster is active.
func (s failoverSetup) callUntilNone(t *testing.T) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if s.src.Active() == "" {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		_, _ = s.geo.Do(tarantool.NewCallRequest("f").Context(ctx), pool.ModeAny).Get()
		cancel()
	}
	t.Fatal("a cluster is still active")
}

// Without an active cluster the clusters are tried again after RetryAfter.
func TestFailover_RetriesAfterRetryAfter(t *testing.T) {
	s := newFailoverSetup(t, fenceOpts(20*time.Millisecond),
		pool.FailoverOpts{RetryAfter: 200 * time.Millisecond})
	s.clusters["dc1"].setPassive()
	s.clusters["dc2"].setPassive()
	s.callUntilNone(t)

	// dc1 has finished its switchover.
	s.clusters["dc1"].setActive("dc1")
	s.waitActive(t, "dc1")
	assert.Zero(t, s.callUntil(t, "dc1"))
}

// With a probe the instances of a passive cluster are fenced as soon as
// they connect: while the clusters are tried again, not a single request
// reaches a passive one.
func TestFailover_Probe(t *testing.T) {
	poolOpts := fenceOpts(10 * time.Millisecond)
	poolOpts.Fence.Probe = func(ctx context.Context, conn *tarantool.Connection) error {
		_, err := conn.Do(tarantool.NewCallRequest("probe").Context(ctx)).Get()
		return err
	}
	s := newFailoverSetup(t, poolOpts, pool.FailoverOpts{RetryAfter: 50 * time.Millisecond})
	s.clusters["dc1"].setPassive()
	s.clusters["dc2"].setPassive()
	s.callUntilNone(t)

	// Both clusters are tried a few times meanwhile.
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		_, err := s.geo.Do(tarantool.NewCallRequest("f").Context(ctx), pool.ModeAny).Get()
		cancel()
		require.Error(t, err)
		require.False(t, isPassive(err), "a request has reached a passive cluster")
	}

	s.clusters["dc2"].setActive("dc2")
	s.waitActive(t, "dc2")
	assert.Zero(t, s.callUntil(t, "dc2"))
}

// reportSource is a ManualSource that records the errors reported to it.
type reportSource struct {
	*pool.ManualSource

	mu      sync.Mutex
	reports []string
}

func (s *reportSource) ReportError(target string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reports = append(s.reports, target+": "+err.Error())
}

func (s *reportSource) all() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.reports...)
}

// Switch.Do and GeoPool requests report errors with the target that served
// the call to a source that implements ErrorReporter.
func TestErrorReporter(t *testing.T) {
	src := &reportSource{ManualSource: pool.NewManualSource("dc1")}
	sw, err := pool.NewSwitch(map[string]string{"dc1": "dc1", "dc2": "dc2"}, src,
		pool.SwitchOpts[string]{})
	require.NoError(t, err)
	defer func() { _ = sw.Close() }()
	_, err = sw.WaitActive(geoCtx(t))
	require.NoError(t, err)

	errFailed := errors.New("failed")
	err = sw.Do(context.Background(), func(string, string) error { return errFailed })
	require.ErrorIs(t, err, errFailed)
	require.NoError(t, sw.Do(context.Background(), func(string, string) error { return nil }))
	assert.Equal(t, []string{"dc1: failed"}, src.all())

	geoSrc := &reportSource{ManualSource: pool.NewManualSource("dc2")}
	dc1, dc2 := newGeoCluster(t, "dc1"), newGeoCluster(t, "dc2")
	setPassive(dc2.inst)
	geo, err := pool.NewGeoPool(map[string]*pool.Pool[struct{}]{"dc1": dc1.pool, "dc2": dc2.pool},
		geoSrc, pool.SwitchOpts[*pool.Pool[struct{}]]{WaitForActive: true})
	require.NoError(t, err)
	defer func() { _ = geo.Close() }()

	fut := geo.Do(tarantool.NewCallRequest("f").Context(geoCtx(t)), pool.ModeRW)
	_, err = fut.Get()
	require.True(t, isPassive(err), err)
	_, _ = fut.Get()
	assert.Equal(t, []string{"dc2: " + err.Error()}, geoSrc.all(), "reported once")
}

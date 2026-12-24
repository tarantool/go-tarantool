package pool_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

// geoCluster is a single-instance cluster whose instance answers calls with
// the cluster name.
type geoCluster struct {
	inst *pooltest.Instance
	pool *pool.Pool[struct{}]
}

func newGeoCluster(t *testing.T, name string) geoCluster {
	t.Helper()
	inst := pooltest.NewInstance(name + "-a")
	inst.SetResult(name)
	p, err := pool.New(pool.Opts[struct{}]{},
		pool.Instance[struct{}]{Name: inst.Name(), Dialer: inst.Dialer()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	return geoCluster{inst: inst, pool: p}
}

func newGeoPool(t *testing.T, active string,
	opts pool.SwitchOpts[*pool.Pool[struct{}]]) (*pool.GeoPool[struct{}],
	*pool.ManualSource, map[string]geoCluster) {
	t.Helper()
	clusters := map[string]geoCluster{
		"dc1": newGeoCluster(t, "dc1"),
		"dc2": newGeoCluster(t, "dc2"),
	}
	pools := map[string]*pool.Pool[struct{}]{}
	for name, c := range clusters {
		pools[name] = c.pool
	}
	src := pool.NewManualSource(active)
	geo, err := pool.NewGeoPool(pools, src, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = geo.Close() })
	return geo, src, clusters
}

func geoCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// switchTo makes the named pool active and waits until it is.
func switchTo(t *testing.T, geo *pool.GeoPool[struct{}], src *pool.ManualSource,
	name string) {
	t.Helper()
	src.Set(name)
	require.Eventually(t, func() bool {
		active, ok := geo.Switch().Active()
		return ok && active == name
	}, 5*time.Second, time.Millisecond)
}

// servedBy returns the cluster that answered the call.
func servedBy(t *testing.T, fut tarantool.Future) string {
	t.Helper()
	var res []string
	require.NoError(t, fut.GetTyped(&res))
	require.Len(t, res, 1)
	return res[0]
}

func TestGeoPool_FollowsActivePool(t *testing.T) {
	geo, src, _ := newGeoPool(t, "dc1", pool.SwitchOpts[*pool.Pool[struct{}]]{})
	_, err := geo.Switch().WaitActive(geoCtx(t))
	require.NoError(t, err)

	assert.Equal(t, "dc1", servedBy(t, geo.Do(tarantool.NewCallRequest("f"), pool.ModeRW)))
	assert.True(t, geo.IsReady(pool.ModeRW))

	switchTo(t, geo, src, "dc2")
	assert.Equal(t, "dc2", servedBy(t, geo.Do(tarantool.NewCallRequest("f"), pool.ModeRW)))
	doer := geo.Doer(pool.Route{Mode: pool.ModeAny})
	assert.Equal(t, "dc2", servedBy(t, doer.Do(tarantool.NewCallRequest("f"))))
}

func TestGeoPool_ReportGetResponse(t *testing.T) {
	dc := newGeoCluster(t, "dc1")
	setPassive(dc.inst)
	src := &reportSource{ManualSource: pool.NewManualSource("dc1")}
	geo, err := pool.NewGeoPool(map[string]*pool.Pool[struct{}]{"dc1": dc.pool}, src,
		pool.SwitchOpts[*pool.Pool[struct{}]]{WaitForActive: true})
	require.NoError(t, err)
	defer func() { _ = geo.Close() }()

	fut := geo.Do(tarantool.NewCallRequest("f").Context(geoCtx(t)), pool.ModeRW)
	resp, err := fut.GetResponse()
	require.NoError(t, err)
	require.NotNil(t, resp)
	_, err = resp.Decode()
	require.True(t, isPassive(err), err)
	want := []string{"dc1: " + err.Error()}
	require.Equal(t, want, src.all())
	_, _ = fut.Get()
	assert.Equal(t, want, src.all(), "reported once")
}

func TestGeoPool_ReportConnectedRequest(t *testing.T) {
	dc1, dc2 := newGeoCluster(t, "dc1"), newGeoCluster(t, "dc2")
	src := &reportSource{ManualSource: pool.NewManualSource("dc2")}
	geo, err := pool.NewGeoPool(map[string]*pool.Pool[struct{}]{"dc1": dc1.pool, "dc2": dc2.pool},
		src, pool.SwitchOpts[*pool.Pool[struct{}]]{WaitForActive: true, DrainTimeout: time.Millisecond})
	require.NoError(t, err)
	defer func() { _ = geo.Close() }()

	// Hold a lease so dc2 still owns the connection after dc1 becomes active.
	_, p, release, err := geo.Switch().Acquire(geoCtx(t))
	require.NoError(t, err)
	defer release()
	plan, err := p.Plan(pool.Route{Mode: pool.ModeRW})
	require.NoError(t, err)
	attempts := slices.Collect(plan)
	require.Len(t, attempts, 1)
	conn, ok := attempts[0].Doer.(*tarantool.Connection)
	require.True(t, ok)
	switchTo(t, geo, src.ManualSource, "dc1")

	// pooltest does not implement SQL, so fail the execution via its context.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stmt := &tarantool.Prepared{Conn: conn, StatementID: 1}
	fut := geo.Do(tarantool.NewExecutePreparedRequest(stmt).Context(ctx), pool.ModeRW)
	require.Empty(t, src.all())
	_, err = fut.Get()
	require.ErrorIs(t, err, context.Canceled)
	want := []string{"dc2: " + err.Error()}
	require.Equal(t, want, src.all())
	_, _ = fut.Get()
	assert.Equal(t, want, src.all(), "reported once with the owner")
}

func TestGeoPool_NoActivePool(t *testing.T) {
	geo, _, _ := newGeoPool(t, "", pool.SwitchOpts[*pool.Pool[struct{}]]{})

	_, err := geo.Do(tarantool.NewCallRequest("f"), pool.ModeRW).Get()
	require.ErrorIs(t, err, pool.ErrNoActiveCluster)
	assert.False(t, geo.IsReady(pool.ModeRW))
	_, err = geo.NewStream(pool.Route{Mode: pool.ModeRW})
	require.ErrorIs(t, err, pool.ErrNoActiveCluster)
}

// With WaitForActive a request waits for an active pool until its context
// is done.
func TestGeoPool_WaitForActive(t *testing.T) {
	geo, src, _ := newGeoPool(t, "",
		pool.SwitchOpts[*pool.Pool[struct{}]]{WaitForActive: true})

	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := geo.Do(tarantool.NewCallRequest("f").Context(short), pool.ModeRW).Get()
	require.ErrorIs(t, err, context.DeadlineExceeded)

	go func() {
		time.Sleep(50 * time.Millisecond)
		src.Set("dc2")
	}()
	fut := geo.Do(tarantool.NewCallRequest("f").Context(geoCtx(t)), pool.ModeRW)
	assert.Equal(t, "dc2", servedBy(t, fut))
}

// A stream stays on the pool where it was created and fails after a switch
// once that pool is parked.
func TestGeoPool_StreamStaysOnItsPool(t *testing.T) {
	geo, src, clusters := newGeoPool(t, "dc1", pool.SwitchOpts[*pool.Pool[struct{}]]{})
	_, err := geo.Switch().WaitActive(geoCtx(t))
	require.NoError(t, err)

	stream, err := geo.NewStream(pool.Route{Mode: pool.ModeRW})
	require.NoError(t, err)
	assert.Equal(t, "dc1", servedBy(t, stream.Do(tarantool.NewCallRequest("f"))))

	switchTo(t, geo, src, "dc2")
	require.Eventually(t, func() bool {
		return clusters["dc1"].pool.Summary().Parked == 1
	}, 5*time.Second, time.Millisecond)
	_, err = stream.Do(tarantool.NewCallRequest("f")).Get()
	require.Error(t, err)
}

// watchLog collects the values of watch events.
type watchLog struct {
	mu     sync.Mutex
	values []any
}

func (l *watchLog) callback(ev tarantool.WatchEvent) {
	l.mu.Lock()
	l.values = append(l.values, ev.Value)
	l.mu.Unlock()
}

func (l *watchLog) last() any {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.values) == 0 {
		return nil
	}
	return l.values[len(l.values)-1]
}

func (l *watchLog) has(v any) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Contains(l.values, v)
}

func TestGeoPool_WatcherFollowsActivePool(t *testing.T) {
	geo, src, clusters := newGeoPool(t, "dc1", pool.SwitchOpts[*pool.Pool[struct{}]]{})
	clusters["dc1"].inst.Broadcast("config", "dc1-v1")
	clusters["dc2"].inst.Broadcast("config", "dc2-v1")

	var log watchLog
	w, err := geo.NewWatcher("config", log.callback, pool.ModeRW)
	require.NoError(t, err)
	defer w.Unregister()
	require.Eventually(t, func() bool { return log.last() == "dc1-v1" },
		5*time.Second, time.Millisecond, "the current value of the active pool")

	switchTo(t, geo, src, "dc2")
	require.Eventually(t, func() bool { return log.last() == "dc2-v1" },
		5*time.Second, time.Millisecond, "the current value of the new active pool")

	// The previous pool is not watched anymore.
	clusters["dc1"].inst.Broadcast("config", "dc1-v2")
	clusters["dc2"].inst.Broadcast("config", "dc2-v2")
	require.Eventually(t, func() bool { return log.last() == "dc2-v2" },
		5*time.Second, time.Millisecond)
	assert.False(t, log.has("dc1-v2"))

	// After Unregister nothing is delivered.
	w.Unregister()
	clusters["dc2"].inst.Broadcast("config", "dc2-v3")
	time.Sleep(50 * time.Millisecond)
	assert.False(t, log.has("dc2-v3"))
}

// Pool and GeoPool are interchangeable for code that sends requests.
func TestRequester(t *testing.T) {
	single := newGeoCluster(t, "single")
	require.NoError(t, single.pool.WaitReady(geoCtx(t), pool.ModeRW))
	geo, _, _ := newGeoPool(t, "dc2", pool.SwitchOpts[*pool.Pool[struct{}]]{})
	_, err := geo.Switch().WaitActive(geoCtx(t))
	require.NoError(t, err)

	call := func(r pool.Requester) string {
		return servedBy(t, r.Do(tarantool.NewCallRequest("f"), pool.ModeRW))
	}
	assert.Equal(t, "single", call(single.pool))
	assert.Equal(t, "dc2", call(geo))
}

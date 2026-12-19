package pool_test

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

// obPlanNames returns the names of the instances of a fresh plan for
// read-only requests.
func obPlanNames(t *testing.T, p *pool.Pool[struct{}]) []string {
	t.Helper()
	plan, err := p.Plan(pool.Route{Mode: pool.ModeRO})
	require.NoError(t, err)
	var names []string
	for at := range plan {
		names = append(names, at.Name)
	}
	return names
}

// A request sent with the doer of a plan attempt is observed: its fencing
// error fences the instance, and later plans skip it.
func TestObserve_PlanAttemptFences(t *testing.T) {
	a, b := pooltest.NewInstance("a"), pooltest.NewInstance("b")
	a.SetResult("a")
	b.SetResult("b")
	p := newFencePool(t, fenceOpts(time.Hour), a, b)
	require.ElementsMatch(t, []string{"a", "b"}, obPlanNames(t, p))

	setPassive(a)
	plan, err := p.Plan(pool.Route{Mode: pool.ModeRO})
	require.NoError(t, err)
	var sent bool
	for at := range plan {
		if at.Name != "a" {
			continue
		}
		_, err := at.Doer.Do(tarantool.NewCallRequest("f")).Get()
		require.True(t, isPassive(err), err)
		sent = true
	}
	require.True(t, sent, "the plan has no attempt for a")

	st, _ := p.Instance("a")
	require.True(t, st.Fenced)
	assert.True(t, isPassive(st.Err), st.Err)
	assert.Equal(t, []string{"b"}, obPlanNames(t, p))
}

// A server error read only with GetResponse fences the instance: the error
// of Tarantool is inside the response, and it is decoded for the observer.
func TestObserve_GetResponseFences(t *testing.T) {
	a, b := pooltest.NewInstance("a"), pooltest.NewInstance("b")
	a.SetResult("a")
	b.SetResult("b")
	p := newFencePool(t, fenceOpts(time.Hour), a, b)

	setPassive(a)
	// Round robin reaches a in two requests.
	var failed int
	for range 2 {
		resp, err := p.Do(tarantool.NewCallRequest("f"), pool.ModeRO).GetResponse()
		require.NoError(t, err, "a server error is not an error of GetResponse")
		if resp.Header().Error != tarantool.ErrorNo {
			failed++
		}
	}
	require.Equal(t, 1, failed)

	st, _ := p.Instance("a")
	require.True(t, st.Fenced)
	assert.True(t, isPassive(st.Err), st.Err)
	for range 4 {
		name, err := call(p)
		require.NoError(t, err)
		assert.Equal(t, "b", name)
	}
}

// A successful request read only with GetResponse ends a series of
// fencings, as one read with Get does.
func TestObserve_GetResponseEndsSeries(t *testing.T) {
	a := pooltest.NewInstance("a")
	a.SetResult("a")
	logs := &msgLog{}
	opts := fenceOpts(50 * time.Millisecond)
	opts.Logger = slog.New(logs)
	p := newFencePool(t, opts, a)

	getResponse := func() tarantool.Response {
		t.Helper()
		resp, err := p.Do(tarantool.NewCallRequest("f"), pool.ModeRO).GetResponse()
		require.NoError(t, err)
		return resp
	}

	setPassive(a)
	resp := getResponse()
	require.NotEqual(t, tarantool.ErrorNo, resp.Header().Error)
	require.Eventually(t, func() bool { return !fenced(p) },
		5*time.Second, time.Millisecond)

	a.SetResult("a")
	resp = getResponse()
	require.Equal(t, tarantool.ErrorNo, resp.Header().Error)

	assert.Equal(t, []string{
		"WARN " + pool.LogMsgInstanceFenced,
		"DEBUG " + pool.LogMsgInstanceFenceExpired,
		"INFO " + pool.LogMsgInstanceUnfenced,
	}, logs.fenceMsgs())
}

// DoOn results are observed: an error of a request sent with DoOn fences
// the instance, the fenced instance is still reachable by DoOn, and after
// the fence expires its errors fence it again within the same series.
func TestObserve_DoOnFences(t *testing.T) {
	a, b := pooltest.NewInstance("a"), pooltest.NewInstance("b")
	a.SetResult("a")
	b.SetResult("b")
	logs := &msgLog{}
	opts := pool.Opts[struct{}]{
		Logger: slog.New(logs),
		Fence: pool.FenceOpts{
			IsFenced: isPassive,
			Backoff:  pool.ExponentialBackoff{Min: 200 * time.Millisecond, Max: time.Hour},
		},
	}
	p := newFencePool(t, opts, a, b)
	doOn := func() error {
		_, err := p.DoOn(tarantool.NewCallRequest("f"), "a").Get()
		return err
	}

	setPassive(a)
	err := doOn()
	require.True(t, isPassive(err), err)
	require.True(t, fenced(p))

	served := a.Served(iproto.IPROTO_CALL)
	err = doOn()
	require.True(t, isPassive(err), err)
	assert.Equal(t, served+1, a.Served(iproto.IPROTO_CALL), "DoOn reaches the fenced instance")
	for range 4 {
		name, err := call(p)
		require.NoError(t, err)
		assert.Equal(t, "b", name)
	}

	require.Eventually(t, func() bool { return !fenced(p) },
		5*time.Second, time.Millisecond)
	start := time.Now()
	err = doOn()
	require.True(t, isPassive(err), err)
	st, _ := p.Instance("a")
	require.True(t, st.Fenced)
	assert.Greater(t, st.FencedUntil.Sub(start), 300*time.Millisecond,
		"the second fence of the series is longer")

	assert.Equal(t, []string{
		"WARN " + pool.LogMsgInstanceFenced,
		"DEBUG " + pool.LogMsgInstanceFenceExpired,
		"DEBUG " + pool.LogMsgInstanceStillFenced,
	}, logs.fenceMsgs())
}

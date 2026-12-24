package pool

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

const obPassiveMsg = "DML is blocked, cluster is passive"

// obIsPassive recognizes the error set by obSetPassive.
func obIsPassive(err error) bool {
	var se tarantool.ServerError
	return errors.As(err, &se) && se.Msg == obPassiveMsg
}

// obSetPassive makes the instance reject calls with a server error.
func obSetPassive(inst *pooltest.Instance) {
	inst.SetError(iproto.ER_PROC_LUA, obPassiveMsg)
}

// obMonitor makes every connected instance a ready replica and hands its
// view to the test, which decides whether to observe results. A value sent
// to fail makes the running monitor fail, so the pool reconnects.
type obMonitor struct {
	views chan MonitorView
	fail  chan error
}

func (m obMonitor) Run(ctx context.Context, v MonitorView) error {
	v.Set(Status{Role: RoleReplica})
	select {
	case m.views <- v:
	case <-ctx.Done():
		return nil
	}
	select {
	case <-ctx.Done():
		return nil
	case err := <-m.fail:
		return err
	}
}

// obNewPool creates a ready pool of the instances with obMonitor.
func obNewPool(t *testing.T, insts ...*pooltest.Instance) (*Pool[zone], obMonitor) {
	t.Helper()
	m := obMonitor{views: make(chan MonitorView, 8), fail: make(chan error)}
	opts := testOpts()
	opts.Monitor = m
	members := make([]Instance[zone], 0, len(insts))
	for _, inst := range insts {
		members = append(members, Instance[zone]{Name: inst.Name(), Dialer: inst.Dialer()})
	}
	p, err := New(opts, members...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))
	return p, m
}

// obNextView returns the view of the next connection the monitor runs for.
func obNextView(t *testing.T, m obMonitor) MonitorView {
	t.Helper()
	select {
	case v := <-m.views:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("the monitor has not started")
		return nil
	}
}

// obResults records the results passed to an observer.
type obResults struct {
	mu   sync.Mutex
	errs []error
}

func (r *obResults) observe(err error) {
	r.mu.Lock()
	r.errs = append(r.errs, err)
	r.mu.Unlock()
}

func (r *obResults) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.errs)
}

func (r *obResults) last() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.errs) == 0 {
		return nil
	}
	return r.errs[len(r.errs)-1]
}

// obIsObserved reports whether the future is wrapped for an observer.
func obIsObserved(fut tarantool.Future) bool {
	_, ok := fut.(*observedFuture)
	return ok
}

func obCall() tarantool.Request { return tarantool.NewCallRequest("f") }

// obRead is a way to read the result of a future. It returns the error of
// the request, the error of Tarantool included.
type obRead struct {
	name string
	read func(fut tarantool.Future) error
}

var obReads = []obRead{
	{"Get", func(fut tarantool.Future) error {
		_, err := fut.Get()
		return err
	}},
	{"GetTyped", func(fut tarantool.Future) error {
		var res []string
		return fut.GetTyped(&res)
	}},
	{"GetResponse", func(fut tarantool.Future) error {
		resp, err := fut.GetResponse()
		if err != nil {
			return err
		}
		if resp.Header().Error != tarantool.ErrorNo {
			_, err = resp.Decode()
		}
		return err
	}},
}

// Every way to read a result passes it to the observer exactly once, the
// error of Tarantool included, however many times and however the same
// future is read afterwards.
func TestObserve_EveryReadOnce(t *testing.T) {
	a := pooltest.NewInstance("a")
	p, m := obNewPool(t, a)
	res := &obResults{}
	obNextView(t, m).ObserveResults(res.observe)

	for _, failing := range []bool{false, true} {
		for _, first := range obReads {
			name := first.name + "/ok"
			if failing {
				name = first.name + "/error"
			}
			t.Run(name, func(t *testing.T) {
				if failing {
					obSetPassive(a)
				} else {
					a.SetResult("a")
				}
				before := res.count()

				fut := p.Do(obCall(), ModeRO)
				require.True(t, obIsObserved(fut))
				err := first.read(fut)
				require.Equal(t, before+1, res.count())
				if failing {
					require.True(t, obIsPassive(err), err)
					assert.True(t, obIsPassive(res.last()), res.last())
				} else {
					require.NoError(t, err)
					require.NoError(t, res.last())
				}

				// Repeated reads return the same result and are not seen.
				for _, again := range obReads {
					assert.Equal(t, err != nil, again.read(fut) != nil, again.name)
				}
				assert.Equal(t, before+1, res.count())
			})
		}
	}
}

func TestObserve_GetResponseUnknownError(t *testing.T) {
	a := pooltest.NewInstance("a")
	p, m := obNewPool(t, a)
	res := &obResults{}
	obNextView(t, m).ObserveResults(res.observe)

	// Both headers have code zero. Only the second is an error packet.
	resp, err := p.Do(obCall(), ModeRO).GetResponse()
	require.NoError(t, err)
	require.Equal(t, tarantool.ErrorNo, resp.Header().Error)
	require.NoError(t, res.last())
	a.SetError(iproto.ER_UNKNOWN, obPassiveMsg)
	fut := p.Do(obCall(), ModeRO)
	resp, err = fut.GetResponse()
	require.NoError(t, err)
	require.Equal(t, tarantool.ErrorNo, resp.Header().Error)
	_, err = resp.Decode()
	require.True(t, obIsPassive(err), err)
	assert.True(t, obIsPassive(res.last()), res.last())
	_, _ = fut.Get()
	assert.Equal(t, 2, res.count())
}

// Concurrent reads of the same future pass its result to the observer
// once. A future of a connection must not be read concurrently, since its
// response is decoded in place, so the future here holds an error only.
func TestObserve_ConcurrentReadsOnce(t *testing.T) {
	errFailed := errors.New("failed")
	res := &obResults{}
	fut := &observedFuture{
		Future: tarantool.NewFutureWithErr(obCall(), errFailed),
		fn:     res.observe,
	}

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			assert.ErrorIs(t, obReads[i%len(obReads)].read(fut), errFailed)
		}()
	}
	wg.Wait()
	assert.Equal(t, 1, res.count())
	assert.ErrorIs(t, res.last(), errFailed)
}

// A result that is never read is not seen: a future that is only waited
// for with WaitChan or released does not reach the observer. It is a
// documented limitation of observedFuture.
func TestObserve_UnreadResultNotSeen(t *testing.T) {
	a := pooltest.NewInstance("a")
	p, m := obNewPool(t, a)
	res := &obResults{}
	obNextView(t, m).ObserveResults(res.observe)

	for _, failing := range []bool{false, true} {
		if failing {
			obSetPassive(a)
		} else {
			a.SetResult("a")
		}
		served := a.Served(iproto.IPROTO_CALL)

		fut := p.Do(obCall(), ModeRO)
		require.True(t, obIsObserved(fut))
		<-fut.WaitChan()
		<-fut.WaitChan()

		released := p.Do(obCall(), ModeRO)
		require.True(t, obIsObserved(released))
		<-released.WaitChan()
		released.Release()

		assert.Equal(t, served+2, a.Served(iproto.IPROTO_CALL), "the requests are served")
		assert.Zero(t, res.count(), "failing: %v", failing)
	}
}

// ObserveResults(nil) unsubscribes the observer: futures are not wrapped
// anymore and plans yield the bare connection.
func TestObserve_NilUnsubscribes(t *testing.T) {
	a := pooltest.NewInstance("a")
	a.SetResult("a")
	p, m := obNewPool(t, a)
	v := obNextView(t, m)
	res := &obResults{}
	r := Route{Mode: ModeRO}

	// attempts returns the doers of the plan for the route.
	attempts := func() []tarantool.Doer {
		t.Helper()
		plan, err := p.Plan(r)
		require.NoError(t, err)
		var doers []tarantool.Doer
		for at := range plan {
			doers = append(doers, at.Doer)
		}
		require.Len(t, doers, 1)
		return doers
	}
	// futures sends a request in every way the pool has.
	futures := func() map[string]tarantool.Future {
		return map[string]tarantool.Future{
			"Do":      p.Do(obCall(), ModeRO),
			"DoRoute": p.DoRoute(obCall(), r),
			"DoOn":    p.DoOn(obCall(), "a"),
			"Doer":    p.Doer(r).Do(obCall()),
			"Plan":    attempts()[0].Do(obCall()),
		}
	}

	v.ObserveResults(res.observe)
	assert.IsType(t, observedDoer[zone]{}, attempts()[0])
	for name, fut := range futures() {
		assert.True(t, obIsObserved(fut), name)
		_, err := fut.Get()
		require.NoError(t, err, name)
	}
	require.Equal(t, 5, res.count())

	v.ObserveResults(nil)
	assert.Same(t, connOf(p, "a"), attempts()[0], "the plan yields the bare connection")
	for name, fut := range futures() {
		assert.False(t, obIsObserved(fut), name)
		_, err := fut.Get()
		require.NoError(t, err, name)
	}
	assert.Equal(t, 5, res.count(), "nothing is seen after the unsubscription")
}

// An observer belongs to the connection of its monitor: after a reconnect
// it does not see the requests to the new connection, a late
// ObserveResults of the old monitor does nothing, and the observer of the
// new connection does not see the requests sent to the old one by a doer
// taken before the reconnect.
func TestObserve_BoundToConnection(t *testing.T) {
	a := pooltest.NewInstance("a")
	a.SetResult("a")
	p, m := obNewPool(t, a)
	oldView := obNextView(t, m)
	oldRes, newRes := &obResults{}, &obResults{}
	oldView.ObserveResults(oldRes.observe)
	oldConn := connOf(p, "a")

	plan, err := p.Plan(Route{Mode: ModeRO})
	require.NoError(t, err)
	var oldDoer tarantool.Doer
	for at := range plan {
		oldDoer = at.Doer
	}
	require.IsType(t, observedDoer[zone]{}, oldDoer)
	_, err = oldDoer.Do(obCall()).Get()
	require.NoError(t, err)
	require.Equal(t, 1, oldRes.count())

	m.fail <- errors.New("reconnect")
	newView := obNextView(t, m)
	require.Eventually(t, func() bool {
		conn := connOf(p, "a")
		return conn != nil && conn != oldConn
	}, 5*time.Second, time.Millisecond)

	fut := p.Do(obCall(), ModeRO)
	assert.False(t, obIsObserved(fut), "the old observer is gone")
	_, err = fut.Get()
	require.NoError(t, err)

	oldView.ObserveResults(oldRes.observe)
	fut = p.Do(obCall(), ModeRO)
	assert.False(t, obIsObserved(fut), "the retired view does not observe")
	_, err = fut.Get()
	require.NoError(t, err)
	assert.Equal(t, 1, oldRes.count())

	newView.ObserveResults(newRes.observe)
	_, err = p.Do(obCall(), ModeRO).Get()
	require.NoError(t, err)
	assert.Equal(t, 1, newRes.count())

	// The doer of the old plan sends to the closed old connection.
	fut = oldDoer.Do(obCall())
	assert.False(t, obIsObserved(fut), "the new observer is for another connection")
	_, err = fut.Get()
	require.Error(t, err)
	assert.Equal(t, 1, newRes.count())
	assert.Equal(t, 1, oldRes.count())
}

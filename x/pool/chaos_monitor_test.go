package pool

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

const (
	// cmChaosDuration is the default length of the chaos.
	cmChaosDuration = 2 * time.Second
	// cmDurationEnv overrides the length of the chaos, for example "1m".
	cmDurationEnv = "XPOOL_CHAOS_MONITOR_DURATION"
	// cmSeedEnv sets the seed of the chaos to repeat a run.
	cmSeedEnv = "XPOOL_CHAOS_MONITOR_SEED"
	// cmPassiveMsg starts the error of an instance that rejects requests.
	// The name of the instance follows it.
	cmPassiveMsg = "cm: cluster is passive on "
	// cmKeptViews limits the number of views of finished runs kept for the
	// calls after Close.
	cmKeptViews = 64
	// cmMaxViolations limits the number of recorded violations.
	cmMaxViolations = 20
)

var (
	errCmFenced = errors.New("cm: fenced by the monitor")
	errCmBroken = errors.New("cm: the monitor has failed")
)

// cmIsPassive recognizes the error of an instance that rejects requests.
func cmIsPassive(err error) bool {
	var se tarantool.ServerError
	return errors.As(err, &se) && strings.HasPrefix(se.Msg, cmPassiveMsg)
}

// cmServedBy returns the name of the instance that has served a call: its
// result or its error of a rejected request names it.
func cmServedBy(res []string, err error) (string, bool) {
	if err == nil {
		if len(res) == 1 {
			return res[0], true
		}
		return "", false
	}
	var se tarantool.ServerError
	if errors.As(err, &se) && strings.HasPrefix(se.Msg, cmPassiveMsg) {
		return strings.TrimPrefix(se.Msg, cmPassiveMsg), true
	}
	return "", false
}

// cmInst is an instance of the chaos: a fake server, the role the monitor
// reports for it and the fence the monitor has published.
type cmInst struct {
	name string
	srv  *pooltest.Instance
	// role is the role the monitor reports.
	role atomic.Uint32
	// roleCh asks the current run to report the role.
	roleCh chan struct{}
	// failCh makes the current run return the error, nil included.
	failCh chan error

	// mu serializes the statuses of the monitor for the instance with the
	// fields below.
	mu sync.Mutex
	// fenced is set when a fence of the monitor is published for the
	// routable connection: from then on requests must bypass the instance.
	fenced bool
	// gen changes before every status without a fence, so a request can
	// tell whether the instance may have been unfenced while it was sent.
	gen uint64
}

func (in *cmInst) desired() Role { return Role(in.role.Load()) }

// cmFence is the fence of an instance as seen when a request starts.
type cmFence struct {
	fenced bool
	gen    uint64
}

func (in *cmInst) fence() cmFence {
	in.mu.Lock()
	defer in.mu.Unlock()
	return cmFence{fenced: in.fenced, gen: in.gen}
}

// cmMonitor is a Monitor that reports random roles and fences, flaps the
// fence from goroutines that may outlive Run, and fails at random.
type cmMonitor struct {
	seed  uint64
	insts map[string]*cmInst
	// started is closed when pool is set.
	started chan struct{}
	pool    *Pool[zone]
	// quiet stops fences and failures, so the pool can settle.
	quiet  atomic.Bool
	runSeq atomic.Uint64

	runs, maxRuns atomic.Int64
	observed      atomic.Int64
	refreshes     atomic.Int64
	failures      atomic.Int64
	flaps         atomic.Int64
	lateSets      atomic.Int64
	dropped       atomic.Int64

	// late tracks the goroutines that may outlive Run.
	late sync.WaitGroup

	mu sync.Mutex
	// live holds the connections of the runs that have not returned.
	live map[*tarantool.Connection]struct{}
	// kept holds the views of finished runs.
	kept []MonitorView
}

var _ Monitor = (*cmMonitor)(nil)

func (m *cmMonitor) Run(ctx context.Context, v MonitorView) error {
	n := m.runs.Add(1)
	defer m.runs.Add(-1)
	for {
		top := m.maxRuns.Load()
		if n <= top || m.maxRuns.CompareAndSwap(top, n) {
			break
		}
	}
	select {
	case <-m.started:
	case <-ctx.Done():
		return nil
	}

	in := m.insts[v.Name()]
	conn := v.Conn()
	rng := rand.New(rand.NewPCG(m.seed, m.runSeq.Add(1)))
	m.mu.Lock()
	m.live[conn] = struct{}{}
	m.mu.Unlock()

	done := make(chan struct{})
	defer func() {
		m.mu.Lock()
		delete(m.live, conn)
		if len(m.kept) == cmKeptViews {
			m.kept = m.kept[1:]
		}
		m.kept = append(m.kept, v)
		m.mu.Unlock()
		close(done)
		// Every run reports one status after it has returned.
		m.flap(in, v, rng.Uint64(), done, true)
	}()

	v.ObserveResults(func(error) { m.observed.Add(1) })

	// The instance is connected but not ready until the first status.
	if d := rng.IntN(5); d > 0 {
		select {
		case <-time.After(time.Duration(d) * time.Millisecond):
		case <-ctx.Done():
			return nil
		}
	}
	m.set(in, v, m.status(in, rng))

	tick := time.NewTicker(time.Duration(2+rng.IntN(10)) * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-v.Refresh():
			m.refreshes.Add(1)
			m.set(in, v, m.status(in, rng))
		case <-in.roleCh:
			m.set(in, v, m.status(in, rng))
		case err := <-in.failCh:
			if m.quiet.Load() {
				continue
			}
			m.failures.Add(1)
			// A return without an error is a failure too.
			return err
		case <-tick.C:
			if !m.quiet.Load() && rng.IntN(4) == 0 {
				m.flap(in, v, rng.Uint64(), done, false)
			}
		}
	}
}

// status returns a random status with the role of the instance. It never
// fences while the monitor is quiet.
func (m *cmMonitor) status(in *cmInst, rng *rand.Rand) Status {
	s := Status{
		Role:    in.desired(),
		Latency: time.Duration(rng.IntN(1000)) * time.Microsecond,
	}
	if !m.quiet.Load() && rng.IntN(4) == 0 {
		s.Fenced = true
		s.Err = errCmFenced
		if rng.IntN(2) == 0 {
			s.FencedUntil = time.Now().Add(time.Duration(rng.IntN(100)) * time.Millisecond)
		}
	}
	return s
}

// flap fences and unfences the instance from a goroutine. Unless it is
// bound to the run, it goes on after the run has returned. With last it
// reports a single status after the run has returned.
func (m *cmMonitor) flap(in *cmInst, v MonitorView, seed uint64, done chan struct{},
	last bool) {
	m.late.Add(1)
	go func() {
		defer m.late.Done()
		rng := rand.New(rand.NewPCG(m.seed, seed))
		bound := !last && rng.IntN(2) == 0
		count := 1 + rng.IntN(4)
		if last {
			count = 1
		}
		for range count {
			time.Sleep(time.Duration(rng.IntN(3000)) * time.Microsecond)
			select {
			case <-done:
				if bound {
					return
				}
				m.lateSets.Add(1)
			default:
			}
			s := Status{Role: in.desired()}
			if rng.IntN(2) == 0 {
				s.Fenced, s.Err = true, errCmFenced
			}
			m.set(in, v, s)
			m.flaps.Add(1)
		}
	}()
}

// set reports the status and records the fence once routing sees it. A
// fence is never reported while the monitor is quiet.
func (m *cmMonitor) set(in *cmInst, v MonitorView, s Status) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if s.Fenced && m.quiet.Load() {
		return
	}
	if !s.Fenced {
		// The instance may get requests as soon as Set starts.
		in.gen++
		in.fenced = false
	}
	v.Set(s)
	if !s.Fenced {
		return
	}

	// The fence is visible to routing when Set returns, unless the view is
	// retired: then the status is dropped.
	pv := m.pool.view.Load()
	i, ok := pv.lay.index[in.name]
	if !ok || pv.conns[i] != v.Conn() {
		return
	}
	if pv.states[i].Fenced {
		in.fenced = true
	} else {
		// The connection is leaving the pool but is still routable.
		m.dropped.Add(1)
	}
}

// cmViolations collects the broken invariants.
type cmViolations struct {
	mu    sync.Mutex
	count int
	msgs  []string
}

func (c *cmViolations) addf(format string, args ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.count++
	if len(c.msgs) < cmMaxViolations {
		c.msgs = append(c.msgs, fmt.Sprintf(format, args...))
	}
}

func (c *cmViolations) report(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, msg := range c.msgs {
		t.Error(msg)
	}
	if c.count > len(c.msgs) {
		t.Errorf("%d more violations", c.count-len(c.msgs))
	}
}

// cmCheckView checks the invariants of a published view: every routable
// connection belongs to a ready instance that is not fenced, a ready
// instance of an active pool has a connection, and the connection is open
// unless a newer view is published already.
func cmCheckView(p *Pool[zone], vs *cmViolations) {
	v := p.view.Load()
	routable := make(map[*tarantool.Connection]bool, len(v.conns))
	for i, st := range v.states {
		conn := v.conns[i]
		if st.Fenced && st.Health != HealthReady {
			vs.addf("instance %s is fenced and %s", st.Name, st.Health)
		}
		if v.state != stateActive {
			if conn != nil {
				vs.addf("inactive pool routes to instance %s", st.Name)
			}
			continue
		}
		if (st.Health == HealthReady) != (conn != nil) {
			vs.addf("instance %s is %s with connection %p", st.Name, st.Health, conn)
			continue
		}
		if conn == nil {
			continue
		}
		if conn.ClosedNow() && p.view.Load() == v {
			vs.addf("instance %s is ready with a closed connection", st.Name)
		}
		if !st.Fenced {
			routable[conn] = true
		}
	}
	if len(v.ready) != len(v.readyEnds) {
		vs.addf("%d ready connections and %d endpoints", len(v.ready), len(v.readyEnds))
	}
	for k, conn := range v.ready {
		if !routable[conn] {
			vs.addf("connection of %s is routed but not ready or fenced",
				v.readyEnds[k].inst.Name)
		}
	}

	s := p.Summary()
	if s.Total != s.Ready+s.Connecting+s.Down+s.Parked {
		vs.addf("summary does not add up: %+v", s)
	}
	if s.Fenced > s.Ready || len(s.Masters) > s.Ready {
		vs.addf("summary has more fenced or masters than ready: %+v", s)
	}
}

// cmChaos is the state of a chaos run.
type cmChaos struct {
	p     *Pool[zone]
	m     *cmMonitor
	names []string
	vs    cmViolations

	reads, routed, checkedViews, checkedFences atomic.Int64
}

// call sends a call by Do or along a plan, reads the result and checks
// that it is not served by an instance that must be bypassed.
func (c *cmChaos) call(r *rand.Rand) {
	fences := make(map[string]cmFence, len(c.names))
	for _, name := range c.names {
		fences[name] = c.m.insts[name].fence()
	}
	before := c.p.view.Load()

	mode := Mode(r.IntN(5))
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	req := tarantool.NewCallRequest("f").Context(ctx)

	var fut tarantool.Future
	if r.IntN(2) == 0 {
		fut = c.p.Do(req, mode)
	} else {
		plan, err := c.p.Plan(Route{Mode: mode})
		if err != nil {
			return
		}
		for a := range plan {
			fut = a.Doer.Do(req)
			break
		}
		if fut == nil {
			return
		}
	}

	var res []string
	err := fut.GetTyped(&res)
	c.reads.Add(1)
	if r.IntN(4) == 0 {
		// A result read twice is observed once.
		_ = fut.GetTyped(&res)
	}
	name, ok := cmServedBy(res, err)
	if !ok {
		return
	}
	c.routed.Add(1)

	if f := fences[name]; f.fenced {
		c.checkedFences.Add(1)
		if c.m.insts[name].fence().gen == f.gen {
			c.vs.addf("routed request served by %s, fenced by the monitor", name)
		}
	}
	if c.p.view.Load() != before {
		return
	}
	// The request was routed by the view it started with.
	c.checkedViews.Add(1)
	i, known := before.lay.index[name]
	switch {
	case !known:
		c.vs.addf("routed request served by %s, unknown to the view", name)
	case before.conns[i] == nil:
		c.vs.addf("routed request served by %s, %s in the view", name, before.states[i].Health)
	case before.states[i].Fenced:
		c.vs.addf("routed request served by %s, fenced in the view", name)
	}
}

// cmDuration returns the length of the chaos.
func cmDuration(t *testing.T) time.Duration {
	t.Helper()
	s := os.Getenv(cmDurationEnv)
	if s == "" {
		return cmChaosDuration
	}
	d, err := time.ParseDuration(s)
	require.NoError(t, err, cmDurationEnv)
	return d
}

// cmSeed returns the seed of the chaos.
func cmSeed(t *testing.T) uint64 {
	t.Helper()
	s := os.Getenv(cmSeedEnv)
	if s == "" {
		return rand.Uint64()
	}
	seed, err := strconv.ParseUint(s, 10, 64)
	require.NoError(t, err, cmSeedEnv)
	return seed
}

func cmInstance(in *cmInst) Instance[zone] {
	return Instance[zone]{Name: in.name, Dialer: in.srv.Dialer()}
}

// TestChaosMonitor_FenceFlaps runs a pool with Opts.Fence on top of a
// monitor that changes roles, flaps fences from goroutines that outlive its
// runs and fails at random, while other goroutines refresh, remove and add
// instances, deactivate and activate the pool, make instances reject
// requests and send requests by Do and Plan.
//
// It checks continuously that a routed request never reaches an instance
// whose fence or non-ready state was published before the request started,
// that no instance is ready with a closed connection, and that the summary
// adds up. In the end the pool settles on the last roles, and after Close
// no run of the monitor is left and late statuses change nothing.
//
// The chaos lasts for cmChaosDuration, or for XPOOL_CHAOS_MONITOR_DURATION.
// XPOOL_CHAOS_MONITOR_SEED repeats the random choices of a run as far as the
// scheduling allows.
func TestChaosMonitor_FenceFlaps(t *testing.T) {
	if testing.Short() {
		t.Skip("a long test")
	}
	baseline := runtime.NumGoroutine()
	seed := cmSeed(t)
	t.Logf("seed %d (%s=%d to repeat)", seed, cmSeedEnv, seed)

	names := []string{"a", "b", "c", "d"}
	m := &cmMonitor{
		seed:    seed,
		insts:   make(map[string]*cmInst, len(names)),
		started: make(chan struct{}),
		live:    map[*tarantool.Connection]struct{}{},
	}
	insts := make([]Instance[zone], 0, len(names))
	for i, name := range names {
		in := &cmInst{
			name:   name,
			srv:    pooltest.NewInstance(name),
			roleCh: make(chan struct{}, 1),
			failCh: make(chan error, 1),
		}
		in.srv.SetResult(name)
		in.role.Store(uint32(RoleReplica))
		if i == 0 {
			in.role.Store(uint32(RoleMaster))
		}
		m.insts[name] = in
		insts = append(insts, cmInstance(in))
	}

	p, err := New(Opts[zone]{
		Monitor:        m,
		CheckInterval:  20 * time.Millisecond,
		CheckTimeout:   50 * time.Millisecond,
		ConnectTimeout: 200 * time.Millisecond,
		Reconnect:      ExponentialBackoff{Min: 2 * time.Millisecond, Max: 10 * time.Millisecond},
		Fence: FenceOpts{
			IsFenced: cmIsPassive,
			Backoff:  ExponentialBackoff{Min: 2 * time.Millisecond, Max: 20 * time.Millisecond},
			Probe: func(ctx context.Context, conn *tarantool.Connection) error {
				_, err := conn.Do(tarantool.NewCallRequest("probe").Context(ctx)).Get()
				return err
			},
		},
	}, insts...)
	require.NoError(t, err)
	m.pool = p
	close(m.started)
	c := &cmChaos{p: p, m: m, names: names}

	ctx, stop := context.WithTimeout(context.Background(), cmDuration(t))
	defer stop()

	var wg sync.WaitGroup
	var ops, workers atomic.Uint64
	run := func(f func(r *rand.Rand)) {
		r := rand.New(rand.NewPCG(seed, 1<<32+workers.Add(1)))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				f(r)
				ops.Add(1)
			}
		}()
	}
	sleep := func(r *rand.Rand, upTo time.Duration) {
		time.Sleep(time.Duration(r.Int64N(int64(upTo))))
	}
	short := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 50*time.Millisecond)
	}
	pick := func(r *rand.Rand) *cmInst { return m.insts[names[r.IntN(len(names))]] }

	// Roles.
	run(func(r *rand.Rand) {
		in := pick(r)
		role := RoleReplica
		if r.IntN(3) == 0 {
			role = RoleMaster
		}
		in.role.Store(uint32(role))
		select {
		case in.roleCh <- struct{}{}:
		default:
		}
		sleep(r, 2*time.Millisecond)
	})
	// Failures of the monitor: an error or a return without one.
	run(func(r *rand.Rand) {
		var err error
		if r.IntN(2) == 0 {
			err = errCmBroken
		}
		select {
		case pick(r).failCh <- err:
		default:
		}
		sleep(r, 30*time.Millisecond)
	})
	// Instances that reject requests: errors fence them.
	run(func(r *rand.Rand) {
		in := pick(r)
		if r.IntN(4) == 0 {
			in.srv.SetError(iproto.ER_PROC_LUA, cmPassiveMsg+in.name)
		} else {
			in.srv.SetResult(in.name)
		}
		sleep(r, 5*time.Millisecond)
	})
	// Refreshes and the composition.
	run(func(r *rand.Rand) {
		in := pick(r)
		if r.IntN(8) == 0 {
			rc, cancel := short()
			_ = p.Remove(rc, in.name)
			cancel()
			_ = p.Add(cmInstance(in))
		} else {
			_ = p.Refresh(in.name)
		}
		sleep(r, 3*time.Millisecond)
	})
	// Deactivation.
	run(func(r *rand.Rand) {
		sleep(r, 100*time.Millisecond)
		dc, cancel := short()
		_ = p.Deactivate(dc)
		cancel()
		ac, cancel := short()
		_ = p.Activate(ac)
		cancel()
	})
	// Invariants of views.
	run(func(r *rand.Rand) {
		cmCheckView(p, &c.vs)
		sleep(r, 200*time.Microsecond)
	})
	// Users.
	for range 4 {
		run(func(r *rand.Rand) {
			switch r.IntN(8) {
			case 0:
				// DoOn reaches fenced instances as well: nothing to check
				// but the observer.
				dctx, cancel := short()
				_, _ = p.DoOn(tarantool.NewCallRequest("f").Context(dctx),
					names[r.IntN(len(names))]).Get()
				cancel()
				c.reads.Add(1)
			case 1:
				_ = p.IsReady(Mode(r.IntN(5)))
			default:
				c.call(r)
			}
		})
	}
	wg.Wait()
	observedInChaos := m.observed.Load()

	// Settle: no more fences and failures, the last roles have one master.
	m.quiet.Store(true)
	for i, name := range names {
		in := m.insts[name]
		in.srv.SetResult(name)
		role := RoleReplica
		if i == 0 {
			role = RoleMaster
		}
		in.role.Store(uint32(role))
		select {
		case in.roleCh <- struct{}{}:
		default:
		}
		if err := p.Add(cmInstance(in)); err != nil {
			require.ErrorIs(t, err, ErrInstanceExists)
		}
	}
	actx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	require.NoError(t, p.Activate(actx))
	cancel()
	require.Eventually(t, func() bool {
		v := p.view.Load()
		settled := len(v.states) == len(names)
		for i, st := range v.states {
			if st.Health != HealthReady || st.Fenced ||
				st.Role != m.insts[st.Name].desired() || v.conns[i] == nil {
				// A refresh reports the last role and drops the fence.
				_ = p.Refresh(st.Name)
				settled = false
			}
		}
		return settled
	}, 5*time.Second, 5*time.Millisecond, "the pool has not settled: %+v", p.Summary())
	cmCheckView(p, &c.vs)

	// Every ready connection is watched by a live run.
	v := p.view.Load()
	m.mu.Lock()
	for i, conn := range v.conns {
		if _, ok := m.live[conn]; !ok {
			c.vs.addf("instance %s is ready without a live run", v.states[i].Name)
		}
	}
	m.mu.Unlock()

	// The summary matches the instances.
	var want Summary
	for st := range p.Instances() {
		want.Total++
		if st.Health == HealthReady {
			want.Ready++
		}
		if st.Role == RoleMaster {
			want.Masters = append(want.Masters, st.Name)
		}
	}
	got := p.Summary()
	assert.Equal(t, want.Total, got.Total)
	assert.Equal(t, want.Ready, got.Ready)
	assert.Equal(t, want.Masters, got.Masters)
	assert.Equal(t, []string{"a"}, got.Masters)
	assert.Zero(t, got.Fenced)

	// Requests are observed again.
	observed := m.observed.Load()
	for range 10 {
		var res []string
		require.NoError(t, p.Do(tarantool.NewCallRequest("f"), ModeAny).GetTyped(&res))
	}
	assert.Equal(t, observed+10, m.observed.Load(), "every result is observed once")

	t.Logf("%d operations, %d reads, %d routed; checked: %d by views, %d by fences",
		ops.Load(), c.reads.Load(), c.routed.Load(), c.checkedViews.Load(),
		c.checkedFences.Load())
	t.Logf("monitor: %d runs at most, %d observed, %d refreshes, %d failures, "+
		"%d flaps, %d late sets, %d fences dropped while routable",
		m.maxRuns.Load(), m.observed.Load(), m.refreshes.Load(), m.failures.Load(),
		m.flaps.Load(), m.lateSets.Load(), m.dropped.Load())
	assert.Positive(t, c.checkedViews.Load()+c.checkedFences.Load(), "nothing is checked")
	assert.LessOrEqual(t, observedInChaos, c.reads.Load(), "more results observed than read")

	// Close waits for every run, and late statuses change nothing.
	closed := make(chan error, 1)
	go func() { closed <- p.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Close hangs after the chaos")
	}
	assert.Zero(t, m.runs.Load(), "runs of the monitor are left after Close")

	lateDone := make(chan struct{})
	go func() {
		m.late.Wait()
		close(lateDone)
	}()
	select {
	case <-lateDone:
	case <-time.After(5 * time.Second):
		t.Fatal("late statuses hang")
	}
	last := p.view.Load()
	m.mu.Lock()
	kept := m.kept
	m.mu.Unlock()
	require.NotEmpty(t, kept)
	for _, mv := range kept {
		mv.Set(Status{Role: RoleMaster})
		mv.Set(Status{Role: RoleReplica, Fenced: true, Err: errCmFenced})
		mv.ObserveResults(func(error) {})
	}
	assert.Same(t, last, p.view.Load(), "a late status has published a view")
	for st := range p.Instances() {
		assert.NotEqual(t, HealthReady, st.Health, st.Name)
		assert.False(t, st.Fenced, st.Name)
	}
	p.mu.Lock()
	for name, e := range p.ends {
		assert.Nil(t, e.observer.Load(), "observer of %s after Close", name)
	}
	p.mu.Unlock()

	_, err = p.Do(tarantool.NewPingRequest(), ModeAny).Get()
	require.ErrorIs(t, err, ErrClosed)
	c.vs.report(t)
	assert.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+5 },
		5*time.Second, 50*time.Millisecond, "goroutines leak: %d, baseline %d",
		runtime.NumGoroutine(), baseline)
}

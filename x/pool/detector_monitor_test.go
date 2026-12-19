package pool

import (
	"context"
	"errors"
	"log/slog"
	"slices"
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

const dmWait = 5 * time.Second

var (
	dmErrDetect     = errors.New("detection failed")
	dmErrNotRunning = errors.New("the instance is not running")
	dmErrWatch      = errors.New("subscription failed")
	dmErrRejected   = errors.New("the connection is rejected")
	dmErrPassive    = errors.New("the cluster is passive")
	dmErrNewer      = errors.New("a newer fence")
)

func dmIsPassive(err error) bool {
	return errors.Is(err, dmErrPassive) || errors.Is(err, dmErrNewer)
}

// dmBackoff computes the pause by a function.
type dmBackoff func(n int) time.Duration

func (b dmBackoff) Next(n int) time.Duration { return b(n) }

// dmRecord is a log record kept by dmLog.
type dmRecord struct {
	level slog.Level
	msg   string
	err   error
}

// dmLog is a slog.Handler that keeps the records.
type dmLog struct {
	mu      sync.Mutex
	records []dmRecord
}

func (l *dmLog) Enabled(context.Context, slog.Level) bool { return true }

func (l *dmLog) Handle(_ context.Context, r slog.Record) error {
	rec := dmRecord{level: r.Level, msg: r.Message}
	r.Attrs(func(a slog.Attr) bool {
		if err, ok := a.Value.Any().(error); ok && a.Key == LogKeyError {
			rec.err = err
		}
		return true
	})
	l.mu.Lock()
	l.records = append(l.records, rec)
	l.mu.Unlock()
	return nil
}

func (l *dmLog) WithAttrs([]slog.Attr) slog.Handler { return l }

func (l *dmLog) WithGroup(string) slog.Handler { return l }

// msgs returns the levels and the messages of the records.
func (l *dmLog) msgs() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.records))
	for _, r := range l.records {
		out = append(out, r.level.String()+" "+r.msg)
	}
	return out
}

// find returns the records with the message.
func (l *dmLog) find(msg string) []dmRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []dmRecord
	for _, r := range l.records {
		if r.msg == msg {
			out = append(out, r)
		}
	}
	return out
}

// dmView is a MonitorView that keeps the reported statuses.
type dmView struct {
	conn    *tarantool.Connection
	refresh chan struct{}
	log     *dmLog
	logger  *slog.Logger

	mu       sync.Mutex
	sets     []Status
	observer func(error)
}

var _ MonitorView = (*dmView)(nil)

func dmNewView(conn *tarantool.Connection) *dmView {
	l := &dmLog{}
	return &dmView{conn: conn, refresh: make(chan struct{}, 1), log: l, logger: slog.New(l)}
}

func (v *dmView) Name() string                { return "a" }
func (v *dmView) Conn() *tarantool.Connection { return v.conn }
func (v *dmView) Refresh() <-chan struct{}    { return v.refresh }
func (v *dmView) Logger() *slog.Logger        { return v.logger }

func (v *dmView) Set(s Status) {
	v.mu.Lock()
	v.sets = append(v.sets, s)
	v.mu.Unlock()
}

func (v *dmView) ObserveResults(fn func(err error)) {
	v.mu.Lock()
	v.observer = fn
	v.mu.Unlock()
}

func (v *dmView) statuses() []Status {
	v.mu.Lock()
	defer v.mu.Unlock()
	return slices.Clone(v.sets)
}

func (v *dmView) roles() []Role {
	var out []Role
	for _, s := range v.statuses() {
		out = append(out, s.Role)
	}
	return out
}

// lastRole returns the role of the last status, RoleUnknown without one.
func (v *dmView) lastRole() Role {
	sets := v.statuses()
	if len(sets) == 0 {
		return RoleUnknown
	}
	return sets[len(sets)-1].Role
}

// dmConnect returns a connection through the dialer that the test closes.
func dmConnect(t *testing.T, d tarantool.Dialer) *tarantool.Connection {
	t.Helper()
	conn, err := tarantool.Connect(t.Context(), d,
		tarantool.Opts{Timeout: time.Hour, SkipSchema: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// dmRunning is a monitor running in a goroutine.
type dmRunning struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// dmStart runs the monitor until the end of the test.
func dmStart(t *testing.T, m Monitor, v MonitorView) *dmRunning {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &dmRunning{cancel: cancel, done: make(chan struct{})}
	go func() {
		r.err = m.Run(ctx, v)
		close(r.done)
	}()
	t.Cleanup(func() {
		cancel()
		<-r.done
	})
	return r
}

// wait returns the result of Run.
func (r *dmRunning) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-r.done:
		return r.err
	case <-time.After(dmWait):
		t.Fatal("the monitor has not returned")
		return nil
	}
}

func (r *dmRunning) returned() bool {
	select {
	case <-r.done:
		return true
	default:
		return false
	}
}

// dmDetector returns the role and the error set by a test and counts the
// checks. It does not implement RoleWatcher.
type dmDetector struct {
	mu     sync.Mutex
	role   Role
	err    error
	checks int
}

var _ RoleDetector = (*dmDetector)(nil)

func (d *dmDetector) Detect(context.Context, *tarantool.Connection) (Role, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.checks++
	return d.role, d.err
}

func (d *dmDetector) set(role Role, err error) {
	d.mu.Lock()
	d.role, d.err = role, err
	d.mu.Unlock()
}

func (d *dmDetector) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.checks
}

// dmWatchDetector is a dmDetector that implements RoleWatcher. WatchRole
// fails with watchErr if it is set.
type dmWatchDetector struct {
	*dmDetector

	watchErr   error
	subscribed chan struct{}
	stopped    atomic.Bool

	mu     sync.Mutex
	update func(Role, error)
}

var _ RoleWatcher = (*dmWatchDetector)(nil)

func dmNewWatchDetector(role Role, watchErr error) *dmWatchDetector {
	return &dmWatchDetector{
		dmDetector: &dmDetector{role: role},
		watchErr:   watchErr,
		subscribed: make(chan struct{}),
	}
}

func (d *dmWatchDetector) WatchRole(_ *tarantool.Connection,
	update func(Role, error)) (func(), error) {
	defer close(d.subscribed)
	if d.watchErr != nil {
		return nil, d.watchErr
	}
	d.mu.Lock()
	d.update = update
	d.mu.Unlock()
	return func() { d.stopped.Store(true) }, nil
}

// push delivers a push as the instance would.
func (d *dmWatchDetector) push(role Role, err error) {
	d.mu.Lock()
	update := d.update
	d.mu.Unlock()
	update(role, err)
}

func (d *dmWatchDetector) waitSubscribed(t *testing.T) {
	t.Helper()
	select {
	case <-d.subscribed:
	case <-time.After(dmWait):
		t.Fatal("WatchRole is not called")
	}
}

// A push with an error makes the monitor check the instance at once, without
// waiting for the next periodic check: the check decides the role, and a
// failed check stops the monitor with its error.
func TestDetectorMonitor_PushErrorRechecks(t *testing.T) {
	d := dmNewWatchDetector(RoleMaster, nil)
	v := dmNewView(dmConnect(t, silentDialer{name: "a"}))
	run := dmStart(t, DetectorMonitor{Detector: d, Interval: time.Hour, Timeout: time.Hour}, v)
	d.waitSubscribed(t)
	require.Equal(t, []Role{RoleMaster}, v.roles())
	require.Equal(t, 1, d.count())

	d.set(RoleReplica, nil)
	d.push(RoleUnknown, dmErrNotRunning)
	require.Eventually(t, func() bool { return v.lastRole() == RoleReplica },
		dmWait, time.Millisecond)
	assert.Equal(t, []Role{RoleMaster, RoleReplica}, v.roles(),
		"the push with an error reports no role by itself")
	assert.Equal(t, 2, d.count())
	assert.False(t, run.returned())

	d.set(RoleUnknown, dmErrDetect)
	d.push(RoleUnknown, dmErrNotRunning)
	require.ErrorIs(t, run.wait(t), dmErrDetect)
	assert.True(t, d.stopped.Load(), "the subscription is stopped")
	assert.Len(t, v.statuses(), 2)
}

// Without pushes the monitor follows role changes by periodic checks: for a
// detector that is not a RoleWatcher and for one whose WatchRole returns
// ErrWatchUnsupported. Neither case is logged.
func TestDetectorMonitor_PollsWithoutWatch(t *testing.T) {
	tests := []struct {
		name     string
		detector func() (RoleDetector, *dmDetector)
	}{
		{
			name: "no RoleWatcher",
			detector: func() (RoleDetector, *dmDetector) {
				d := &dmDetector{role: RoleMaster}
				return d, d
			},
		},
		{
			name: "ErrWatchUnsupported",
			detector: func() (RoleDetector, *dmDetector) {
				d := dmNewWatchDetector(RoleMaster, ErrWatchUnsupported)
				return d, d.dmDetector
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			detector, d := tc.detector()
			v := dmNewView(dmConnect(t, silentDialer{name: "a"}))
			run := dmStart(t, DetectorMonitor{
				Detector: detector,
				Interval: 5 * time.Millisecond,
				Timeout:  time.Hour,
			}, v)

			for _, role := range []Role{RoleReplica, RoleMaster, RoleReplica} {
				d.set(role, nil)
				require.Eventually(t, func() bool { return v.lastRole() == role },
					dmWait, time.Millisecond)
			}
			assert.False(t, run.returned())
			assert.Empty(t, v.log.msgs())
		})
	}
}

// A WatchRole error other than ErrWatchUnsupported is logged as a warning
// with the error, and the monitor goes on with periodic checks.
func TestDetectorMonitor_WatchRoleFailureIsLogged(t *testing.T) {
	d := dmNewWatchDetector(RoleMaster, dmErrWatch)
	v := dmNewView(dmConnect(t, silentDialer{name: "a"}))
	run := dmStart(t, DetectorMonitor{
		Detector: d,
		Interval: 5 * time.Millisecond,
		Timeout:  time.Hour,
	}, v)
	d.waitSubscribed(t)

	d.set(RoleReplica, nil)
	require.Eventually(t, func() bool { return v.lastRole() == RoleReplica },
		dmWait, time.Millisecond)
	checks := d.count()
	require.Eventually(t, func() bool { return d.count() > checks+2 },
		dmWait, time.Millisecond)
	assert.False(t, run.returned())

	assert.Equal(t, []string{"WARN " + LogMsgWatchRoleFailed}, v.log.msgs(),
		"the failure is logged once")
	recs := v.log.find(LogMsgWatchRoleFailed)
	require.Len(t, recs, 1)
	require.ErrorIs(t, recs[0].err, dmErrWatch)
}

// A zero DetectorMonitor works with the defaults: BoxStatusDetector, a
// check every defaultCheckInterval limited by defaultCheckTimeout.
func TestDetectorMonitor_ZeroValueUsesDefaults(t *testing.T) {
	t.Parallel()

	// The instance answers: the role is detected by box.status, and the
	// next check comes after the default interval.
	t.Run("interval", func(t *testing.T) {
		t.Parallel()
		inst := pooltest.NewInstance("a")
		v := dmNewView(dmConnect(t, inst.Dialer()))
		start := time.Now()
		run := dmStart(t, DetectorMonitor{}, v)

		require.Eventually(t, func() bool { return len(v.statuses()) > 0 },
			dmWait, time.Millisecond)
		assert.Equal(t, RoleMaster, v.statuses()[0].Role)
		require.Eventually(t, func() bool {
			return inst.Served(iproto.IPROTO_WATCH_ONCE) >= 2
		}, dmWait, 10*time.Millisecond)
		assert.GreaterOrEqual(t, time.Since(start), defaultCheckInterval)
		assert.False(t, run.returned())
	})

	// The instance never answers: the first check fails after the default
	// timeout.
	t.Run("timeout", func(t *testing.T) {
		t.Parallel()
		v := dmNewView(dmConnect(t, silentDialer{name: "a"}))
		start := time.Now()
		run := dmStart(t, DetectorMonitor{}, v)

		require.ErrorIs(t, run.wait(t), context.DeadlineExceeded)
		assert.GreaterOrEqual(t, time.Since(start), defaultCheckTimeout)
		assert.Empty(t, v.statuses())
	})
}

// dmConnMonitor makes the instance ready and records the connections it
// runs on.
type dmConnMonitor struct {
	mu    sync.Mutex
	conns []*tarantool.Connection
}

func (m *dmConnMonitor) Run(ctx context.Context, v MonitorView) error {
	m.mu.Lock()
	m.conns = append(m.conns, v.Conn())
	m.mu.Unlock()
	v.Set(Status{Role: RoleReplica})
	<-ctx.Done()
	return nil
}

func (m *dmConnMonitor) runs() []*tarantool.Connection {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.conns)
}

// An error of Opts.OnConnect makes the instance down with the error and
// closes the connection; the pool retries, and the monitor runs only for
// the accepted connection.
func TestOnConnectFail_RejectsConnection(t *testing.T) {
	var (
		mu       sync.Mutex
		rejected []*tarantool.Connection
		accepted *tarantool.Connection
		accept   atomic.Bool
	)
	m := &dmConnMonitor{}
	opts := testOpts()
	opts.Monitor = m
	opts.CheckInterval = time.Hour
	opts.OnConnect = func(_ context.Context, name string, conn *tarantool.Connection) error {
		assert.Equal(t, "a", name)
		mu.Lock()
		defer mu.Unlock()
		if !accept.Load() {
			rejected = append(rejected, conn)
			return dmErrRejected
		}
		accepted = conn
		return nil
	}
	p, err := New(opts, silentInstance("a"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })

	rejectedConns := func() []*tarantool.Connection {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(rejected)
	}
	require.Eventually(t, func() bool { return len(rejectedConns()) >= 3 },
		dmWait, time.Millisecond)

	st, _ := p.Instance("a")
	assert.Equal(t, HealthDown, st.Health)
	require.ErrorIs(t, st.Err, dmErrRejected)
	assert.GreaterOrEqual(t, st.Failures, uint32(2))
	assert.Empty(t, m.runs(), "no monitor for a rejected connection")
	for _, conn := range rejectedConns() {
		require.Eventually(t, conn.ClosedNow, dmWait, time.Millisecond)
	}

	accept.Store(true)
	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))
	st, _ = p.Instance("a")
	assert.Equal(t, RoleReplica, st.Role)
	require.NoError(t, st.Err)

	mu.Lock()
	acceptedConn := accepted
	mu.Unlock()
	require.NotNil(t, acceptedConn)
	assert.Equal(t, []*tarantool.Connection{acceptedConn}, m.runs())
	assert.Same(t, acceptedConn, connOf(p, "a"))
	assert.NotContains(t, rejectedConns(), acceptedConn)
	assert.False(t, acceptedConn.ClosedNow())
}

// dmHeldMonitor reports its first status when the test sends it.
type dmHeldMonitor struct {
	release chan Status
}

func (m dmHeldMonitor) Run(ctx context.Context, v MonitorView) error {
	select {
	case s := <-m.release:
		v.Set(s)
	case <-ctx.Done():
		return nil
	}
	<-ctx.Done()
	return nil
}

// dmProbe returns the scripted results in turn, and the last one after
// them, and counts the calls.
type dmProbe struct {
	mu      sync.Mutex
	results []error
	calls   int
}

func (p *dmProbe) probe(context.Context, *tarantool.Connection) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	return p.results[min(p.calls, len(p.results))-1]
}

func (p *dmProbe) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// An instance that the probe fences at the start stays unknown to the pool
// until its inner monitor reports a status, even if the fence expires and
// is probed before that. The first status reaches the pool merged with the
// fence as the probe has left it.
func TestFenceExpire_BeforeFirstInnerStatus(t *testing.T) {
	tests := []struct {
		name   string
		probes []error
		logs   []string
		fenced bool
	}{
		{
			name:   "probe extends the fence",
			probes: []error{dmErrPassive, dmErrPassive},
			logs: []string{
				"WARN " + LogMsgInstanceFenced,
				"DEBUG " + LogMsgInstanceStillFenced,
			},
			fenced: true,
		},
		{
			name:   "probe ends the fence",
			probes: []error{dmErrPassive, nil},
			logs: []string{
				"WARN " + LogMsgInstanceFenced,
				"INFO " + LogMsgInstanceUnfenced,
			},
			fenced: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			probe := &dmProbe{results: tc.probes}
			inner := dmHeldMonitor{release: make(chan Status)}
			m := &fenceMonitor{
				inner: inner,
				opts: FenceOpts{
					IsFenced: dmIsPassive,
					// The first fence expires at once, the second one
					// lasts for the rest of the test.
					Backoff: dmBackoff(func(n int) time.Duration {
						if n == 1 {
							return 10 * time.Millisecond
						}
						return time.Hour
					}),
					Probe: probe.probe,
				},
				timeout: time.Hour,
			}
			v := dmNewView(nil)
			run := dmStart(t, m, v)

			// The expiration logs at its end.
			require.Eventually(t, func() bool { return len(v.log.msgs()) == 2 },
				dmWait, time.Millisecond)
			assert.Equal(t, tc.logs, v.log.msgs())
			assert.Equal(t, 2, probe.count())
			assert.Empty(t, v.statuses(), "no status before the inner monitor reports")

			inner.release <- Status{Role: RoleReplica, Latency: time.Millisecond}
			require.Eventually(t, func() bool { return len(v.statuses()) > 0 },
				dmWait, time.Millisecond)
			s := v.statuses()[0]
			assert.Equal(t, RoleReplica, s.Role)
			assert.Equal(t, time.Millisecond, s.Latency)
			assert.Equal(t, tc.fenced, s.Fenced)
			if tc.fenced {
				require.ErrorIs(t, s.Err, dmErrPassive)
				assert.WithinDuration(t, time.Now().Add(time.Hour), s.FencedUntil, time.Minute)
			} else {
				require.NoError(t, s.Err)
				assert.True(t, s.FencedUntil.IsZero())
			}
			assert.False(t, run.returned())
		})
	}
}

// dmFenceState is a snapshot of a fenceRun.
type dmFenceState struct {
	fenced bool
	until  time.Time
	err    error
	gen    uint64
	fences uint32
}

func dmSnapshot(r *fenceRun) dmFenceState {
	r.mu.Lock()
	defer r.mu.Unlock()
	return dmFenceState{
		fenced: r.fenced,
		until:  r.until,
		err:    r.err,
		gen:    r.gen,
		fences: r.fences.Load(),
	}
}

// dmNewFenceRun returns a fenceRun whose inner monitor has reported a
// status, as fenceMonitor.Run creates it.
func dmNewFenceRun(opts FenceOpts) (*fenceRun, *dmView) {
	v := dmNewView(nil)
	m := &fenceMonitor{opts: opts, timeout: time.Hour}
	r := &fenceRun{m: m, v: v, ctx: context.Background(), wake: make(chan struct{}, 1)}
	v.ObserveResults(r.observe)
	fenceView{MonitorView: v, r: r}.Set(Status{Role: RoleReplica})
	return r, v
}

// An expiration whose fence is replaced while the probe runs does nothing:
// whatever the probe returns, the newer fence, its series and the pool are
// left as they are. An expiration without a fence does not even probe.
func TestFenceExpire_StaleFenceIsIgnored(t *testing.T) {
	hours := dmBackoff(func(n int) time.Duration { return time.Duration(n) * time.Hour })

	for _, tc := range []struct {
		name  string
		probe error
	}{
		{name: "probe rejects", probe: dmErrPassive},
		{name: "probe succeeds", probe: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{}, 1)
			result := make(chan error)
			r, v := dmNewFenceRun(FenceOpts{
				IsFenced: dmIsPassive,
				Backoff:  hours,
				Probe: func(ctx context.Context, _ *tarantool.Connection) error {
					started <- struct{}{}
					select {
					case err := <-result:
						return err
					case <-ctx.Done():
						return ctx.Err()
					}
				},
			})
			r.observe(dmErrPassive)
			require.True(t, dmSnapshot(r).fenced)

			expired := make(chan struct{})
			go func() {
				r.expire(t.Context())
				close(expired)
			}()
			select {
			case <-started:
			case <-time.After(dmWait):
				t.Fatal("the probe has not started")
			}

			// A newer fence replaces the expiring one.
			r.mu.Lock()
			r.armLocked(dmErrNewer)
			r.pushLocked()
			r.mu.Unlock()
			want := dmSnapshot(r)
			sets, logs := len(v.statuses()), v.log.msgs()

			result <- tc.probe
			select {
			case <-expired:
			case <-time.After(dmWait):
				t.Fatal("the expiration has not ended")
			}
			assert.Equal(t, want, dmSnapshot(r))
			assert.Len(t, v.statuses(), sets, "nothing is reported to the pool")
			assert.Equal(t, logs, v.log.msgs())
			last := v.statuses()[sets-1]
			assert.True(t, last.Fenced)
			require.ErrorIs(t, last.Err, dmErrNewer)
		})
	}

	t.Run("not fenced", func(t *testing.T) {
		probe := &dmProbe{results: []error{nil}}
		r, v := dmNewFenceRun(FenceOpts{IsFenced: dmIsPassive, Backoff: hours,
			Probe: probe.probe})
		want := dmSnapshot(r)

		r.expire(t.Context())
		assert.Equal(t, want, dmSnapshot(r))
		assert.Zero(t, probe.count())
		assert.Len(t, v.statuses(), 1)
		assert.Empty(t, v.log.msgs())
	})
}

// A request that succeeds while the instance is fenced, for example one
// sent before the fence, does not end the series of fencings: the next
// fencing goes on with it. A success after the fence has expired does.
func TestFenceExpire_SuccessWhileFencedKeepsSeries(t *testing.T) {
	r, v := dmNewFenceRun(FenceOpts{
		IsFenced: dmIsPassive,
		Backoff:  dmBackoff(func(n int) time.Duration { return time.Duration(n) * time.Hour }),
	})
	v.mu.Lock()
	observe := v.observer
	v.mu.Unlock()
	require.NotNil(t, observe)

	// lastFence returns how long the last reported fence lasts.
	lastFence := func() time.Duration {
		sets := v.statuses()
		s := sets[len(sets)-1]
		require.True(t, s.Fenced)
		return time.Until(s.FencedUntil)
	}

	observe(dmErrPassive)
	assert.InDelta(t, time.Hour, lastFence(), float64(time.Minute))

	observe(nil)
	assert.Equal(t, uint32(1), dmSnapshot(r).fences, "the series goes on")
	assert.Equal(t, []string{"WARN " + LogMsgInstanceFenced}, v.log.msgs())

	r.expire(t.Context())
	assert.False(t, v.statuses()[len(v.statuses())-1].Fenced)
	assert.Equal(t, uint32(1), dmSnapshot(r).fences)

	observe(dmErrPassive)
	assert.InDelta(t, 2*time.Hour, lastFence(), float64(time.Minute),
		"the second fencing in a row")

	r.expire(t.Context())
	observe(nil)
	assert.Equal(t, uint32(0), dmSnapshot(r).fences, "the series is over")

	observe(dmErrPassive)
	assert.InDelta(t, time.Hour, lastFence(), float64(time.Minute),
		"a new series")

	assert.Equal(t, []string{
		"WARN " + LogMsgInstanceFenced,
		"DEBUG " + LogMsgInstanceFenceExpired,
		"DEBUG " + LogMsgInstanceStillFenced,
		"DEBUG " + LogMsgInstanceFenceExpired,
		"INFO " + LogMsgInstanceUnfenced,
		"WARN " + LogMsgInstanceFenced,
	}, v.log.msgs())
}

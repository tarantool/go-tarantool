package pool

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tarantool/go-tarantool/v3"
)

var errMonitorStopped = errors.New("pool: monitor stopped")

// Monitor watches an instance behind a connection and reports its status to
// the pool. It decides whether requests may be routed to the instance: its
// role, and whether the instance is fenced while it stays connected.
//
// The pool runs a monitor for every new connection, after Opts.OnConnect,
// and stops it with the connection. The same Monitor value serves all the
// instances of the pool, so Run keeps the state of the connection in its
// own locals.
type Monitor interface {
	// Run watches the instance until ctx is canceled. The instance becomes
	// ready with the first status passed to MonitorView.Set. An error makes
	// the instance down: the pool closes the connection and reconnects
	// later. A return without an error before ctx is canceled is an error
	// too.
	//
	// Run must return soon after ctx is canceled: the pool waits for it
	// before it reconnects, parks or removes the instance, or closes.
	Run(ctx context.Context, v MonitorView) error
}

// MonitorView is the side of the pool a Monitor works with. Its methods are
// safe for concurrent use. After Run returns, Set does nothing.
type MonitorView interface {
	// Name returns the instance name.
	Name() string
	// Conn returns the connection to the instance. Do not close it: return
	// an error from Run to reconnect.
	Conn() *tarantool.Connection
	// Set reports the status of the instance. The first call makes the
	// instance ready. The change is visible to routing when Set returns.
	Set(s Status)
	// Refresh receives a value when Pool.Refresh asks for an immediate
	// check of the instance.
	Refresh() <-chan struct{}
	// ObserveResults makes the pool pass the result of every request to the
	// connection that is read from its future: nil or the error, including
	// the error of Tarantool in the response. It replaces the previous
	// observer of the connection.
	//
	// fn is called by the goroutine that reads the result, so it must be
	// fast and must not block. Without an observer futures are not wrapped
	// and requests cost nothing extra.
	ObserveResults(fn func(err error))
	// Logger returns the pool logger with the attributes of the instance.
	Logger() *slog.Logger
}

// Status is the state of an instance reported by a Monitor.
type Status struct {
	// Role is the actual role of the instance.
	Role Role
	// Fenced excludes the ready instance from routing without a
	// reconnection until a status without it, see InstanceState.Fenced.
	Fenced bool
	// FencedUntil is when the monitor expects to end the fence, for
	// InstanceState.FencedUntil. It may be zero. It is ignored unless
	// Fenced is true: the pool does not end a fence by itself.
	FencedUntil time.Time
	// Err is the reason of the fence, for InstanceState.Err. It is ignored
	// unless Fenced is true.
	Err error
	// Latency is the duration of the check that produced the status, for
	// InstanceState.CheckLatency. Zero keeps the previous value.
	Latency time.Duration
}

// monitorView is the MonitorView of a single connection of an endpoint.
type monitorView[M any] struct {
	p    *Pool[M]
	e    *endpoint[M]
	conn *tarantool.Connection
	log  *slog.Logger

	// The fields below are guarded by Pool.mu.
	ready bool
	// retired is set when the connection leaves the serve loop, so a late
	// status does not make the instance ready again.
	retired bool
}

var _ MonitorView = (*monitorView[struct{}])(nil)

func (v *monitorView[M]) Name() string                { return v.e.inst.Name }
func (v *monitorView[M]) Conn() *tarantool.Connection { return v.conn }
func (v *monitorView[M]) Refresh() <-chan struct{}    { return v.e.refresh }
func (v *monitorView[M]) Logger() *slog.Logger        { return v.log }

func (v *monitorView[M]) ObserveResults(fn func(err error)) {
	v.p.mu.Lock()
	defer v.p.mu.Unlock()
	if v.retired {
		return
	}
	if fn == nil {
		v.e.observer.Store(nil)
		return
	}
	v.e.observer.Store(&resultObserver{conn: v.conn, fn: fn})
}

func (v *monitorView[M]) Set(s Status) {
	p, e := v.p, v.e
	if !s.Fenced {
		s.FencedUntil, s.Err = time.Time{}, nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if v.retired {
		return
	}
	if s.Latency > 0 {
		e.checkLatency.Store(int64(s.Latency))
	}

	if !v.ready {
		v.ready = true
		p.markReadyLocked(e, v.conn, s)
		e.requestRewatch()
		return
	}

	old := e.st
	if old.Role != s.Role {
		p.updateLocked(e, EventRoleChanged, func(st *InstanceState[M]) {
			st.Role = s.Role
		})
		// Watchers must not be registered from a watch callback of the
		// same connection, and Set may be called from one: let the serve
		// loop do it.
		e.requestRewatch()
	}
	switch {
	case s.Fenced != old.Fenced:
		kind := EventUnfenced
		if s.Fenced {
			kind = EventFenced
		}
		p.updateLocked(e, kind, func(st *InstanceState[M]) { applyFence(e, st, s) })
	case s.Fenced && !s.FencedUntil.Equal(old.FencedUntil):
		// The fence is extended: readers see it, but it is not news.
		p.updateLocked(e, 0, func(st *InstanceState[M]) { applyFence(e, st, s) })
	case s.Fenced:
		e.setErr(s.Err)
	}
}

// applyFence copies the fence of the status into the endpoint state. It is
// called from the update function of a state change.
func applyFence[M any](e *endpoint[M], st *InstanceState[M], s Status) {
	st.Fenced = s.Fenced
	st.FencedUntil = s.FencedUntil
	e.setErr(s.Err)
}

// retire detaches the view from the endpoint: later calls of Set and
// ObserveResults do nothing. It reports whether the instance became ready.
func (v *monitorView[M]) retire() bool {
	v.p.mu.Lock()
	defer v.p.mu.Unlock()
	v.retired = true
	if obs := v.e.observer.Load(); obs != nil && obs.conn == v.conn {
		v.e.observer.Store(nil)
	}
	return v.ready
}

func (e *endpoint[M]) requestRewatch() {
	select {
	case e.rewatch <- struct{}{}:
	default:
	}
}

//
// Results of requests.
//

// resultObserver receives the results of requests to its connection.
type resultObserver struct {
	conn *tarantool.Connection
	fn   func(err error)
}

// do sends the request to the connection of the endpoint. If the monitor
// observes results, the future is wrapped to pass the result to it.
func (p *Pool[M]) do(e *endpoint[M], conn *tarantool.Connection,
	req tarantool.Request) tarantool.Future {
	fut := conn.Do(req)
	obs := e.observer.Load()
	if obs == nil || obs.conn != conn {
		return fut
	}
	return &observedFuture{Future: fut, fn: obs.fn}
}

// doer returns a tarantool.Doer that sends requests to the connection of the
// endpoint, as do does.
func (p *Pool[M]) doer(e *endpoint[M], conn *tarantool.Connection) tarantool.Doer {
	if e.observer.Load() == nil {
		// The doer of a plan is used at once: without an observer now,
		// there is nothing to pass results to.
		return conn
	}
	return observedDoer[M]{pool: p, e: e, conn: conn}
}

type observedDoer[M any] struct {
	pool *Pool[M]
	e    *endpoint[M]
	conn *tarantool.Connection
}

func (d observedDoer[M]) Do(req tarantool.Request) tarantool.Future {
	return d.pool.do(d.e, d.conn, req)
}

// observedFuture passes the result of a request to the observer once, when
// it is read. A result that is never read is not seen.
type observedFuture struct {
	tarantool.Future

	fn      func(err error)
	checked atomic.Bool
}

func (f *observedFuture) Get() ([]any, error) {
	data, err := f.Future.Get()
	f.check(err)
	return data, err
}

func (f *observedFuture) GetTyped(result any) error {
	err := f.Future.GetTyped(result)
	f.check(err)
	return err
}

// GetResponse returns the error of Tarantool inside the response, so it is
// decoded from the response for the observer.
func (f *observedFuture) GetResponse() (tarantool.Response, error) {
	resp, err := f.Future.GetResponse()
	checkErr := err
	if err == nil && resp != nil && responseHasError(resp) {
		_, checkErr = resp.Decode()
	}
	f.check(checkErr)
	return resp, err
}

func responseHasError(resp tarantool.Response) bool {
	if r, ok := resp.(interface{ HasError() bool }); ok {
		return r.HasError()
	}
	return resp.Header().Error != tarantool.ErrorNo
}

func (f *observedFuture) check(err error) {
	if f.checked.CompareAndSwap(false, true) {
		f.fn(err)
	}
}

//
// The default monitor.
//

// DetectorMonitor is the default Monitor. It checks the role with Detector
// right after a connection is established and then every Interval, and
// follows the pushed role changes if Detector implements RoleWatcher. A
// failed check makes the instance down. It never fences an instance.
type DetectorMonitor struct {
	// Detector detects the role. BoxStatusDetector by default.
	Detector RoleDetector
	// Interval is the interval between checks. Opts.CheckInterval by
	// default.
	Interval time.Duration
	// Timeout limits a single check. Opts.CheckTimeout by default.
	Timeout time.Duration
}

var _ Monitor = DetectorMonitor{}

// Run checks the role until ctx is canceled or a check fails.
func (m DetectorMonitor) Run(ctx context.Context, v MonitorView) error {
	detector := m.Detector
	if detector == nil {
		detector = BoxStatusDetector{}
	}
	interval, timeout := m.Interval, m.Timeout
	if interval <= 0 {
		interval = defaultCheckInterval
	}
	if timeout <= 0 {
		timeout = defaultCheckTimeout
	}
	conn := v.Conn()

	var (
		// mu orders the results of checks and pushes: a check that started
		// before a push does not overwrite the newer pushed role.
		mu     sync.Mutex
		pushes uint64
		role   Role
	)
	recheck := make(chan struct{}, 1)

	check := func() error {
		mu.Lock()
		seq := pushes
		mu.Unlock()

		checkCtx, cancel := context.WithTimeout(ctx, timeout)
		start := time.Now()
		detected, err := detector.Detect(checkCtx, conn)
		latency := time.Since(start)
		cancel()
		if err != nil {
			return err
		}

		mu.Lock()
		defer mu.Unlock()
		if pushes == seq {
			role = detected
		}
		v.Set(Status{Role: role, Latency: latency})
		return nil
	}

	if err := check(); err != nil {
		return err
	}

	if w, ok := detector.(RoleWatcher); ok {
		stopWatch, err := w.WatchRole(conn, func(pushed Role, err error) {
			if err != nil {
				// For example, the instance is not running anymore: let
				// the loop recheck it and decide.
				select {
				case recheck <- struct{}{}:
				default:
				}
				return
			}
			mu.Lock()
			defer mu.Unlock()
			pushes++
			role = pushed
			v.Set(Status{Role: role})
		})
		switch {
		case errors.Is(err, ErrWatchUnsupported):
		case err != nil:
			v.Logger().Warn(LogMsgWatchRoleFailed, slog.Any(LogKeyError, err))
		default:
			defer stopWatch()
		}
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		case <-v.Refresh():
		case <-recheck:
		}
		if err := check(); err != nil {
			return err
		}
	}
}

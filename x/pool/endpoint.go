package pool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/tarantool/go-tarantool/v3"
)

var errConnectionClosed = errors.New("pool: connection closed")

// closableDialer remembers the dialed connection so it can be closed while
// tarantool.Connect still uses it.
type closableDialer struct {
	inner tarantool.Dialer

	mu     sync.Mutex
	conn   tarantool.Conn
	closed bool
}

// BypassWatchRateLimit keeps watcher registration from blocking the
// endpoint goroutine that also parks the connection.
func (*closableDialer) BypassWatchRateLimit() bool { return true }

func (d *closableDialer) Dial(ctx context.Context,
	opts tarantool.DialOpts) (tarantool.Conn, error) {
	conn, err := d.inner.Dial(ctx, opts)
	if err != nil {
		return nil, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		_ = conn.Close()
		return nil, errConnectionClosed
	}
	d.conn = conn
	return conn, nil
}

func (d *closableDialer) close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	if d.conn != nil {
		_ = d.conn.Close()
	}
}

type exitReason uint8

const (
	// exitStop means that the endpoint is removed or the pool is closed.
	exitStop exitReason = iota
	// exitPark means that the pool is deactivated.
	exitPark
	// exitFail means that the connection or a role check failed.
	exitFail
)

// run serves an endpoint until it is removed or the pool is closed.
func (p *Pool[M]) run(e *endpoint[M]) {
	defer p.wg.Done()
	defer close(e.done)
	defer func() {
		p.mu.Lock()
		delete(p.running, e)
		p.mu.Unlock()
	}()

	failures := 0
	for {
		if !p.waitActive(e) {
			return
		}

		conn, notify, err := p.connect(e)
		if err != nil {
			if e.ctx.Err() != nil {
				return
			}
			failures++
			p.markDown(e, err)
			if !p.pause(e, failures) {
				return
			}
			continue
		}

		reason, wasReady := p.serve(e, conn, notify)
		switch reason {
		case exitStop:
			return
		case exitPark:
			failures = 0
		case exitFail:
			if wasReady {
				failures = 0
			}
			failures++
			if !p.pause(e, failures) {
				return
			}
		}
	}
}

// waitActive blocks while the pool is parked. It returns false if the
// endpoint must stop.
func (p *Pool[M]) waitActive(e *endpoint[M]) bool {
	for {
		if e.ctx.Err() != nil {
			return false
		}

		p.mu.Lock()
		state, changed := p.state, p.stateCh
		switch state {
		case stateClosed:
			p.mu.Unlock()
			return false
		case stateActive:
			if e.st.Health == HealthParked {
				p.updateLocked(e, 0, func(st *InstanceState[M]) {
					st.Health = HealthConnecting
				})
			}
			p.mu.Unlock()
			return true
		case stateParked:
			if e.st.Health != HealthParked {
				p.detachLocked(e, HealthParked, nil, EventParked)
			}
			p.mu.Unlock()
		}

		select {
		case <-changed:
		case <-e.ctx.Done():
			return false
		}
	}
}

func (p *Pool[M]) connect(e *endpoint[M]) (*tarantool.Connection, chan tarantool.ConnEvent, error) {
	e.attempts.Add(1)

	opts := e.inst.Opts
	notify := make(chan tarantool.ConnEvent, 16)
	opts.Notify = notify
	if opts.Logger == nil {
		opts.Logger = p.connLogger
	}

	ctx, cancel := context.WithTimeout(e.ctx, p.opts.ConnectTimeout)
	defer cancel()

	// tarantool.Connect limits only dialing by the context: the schema is
	// loaded after it without a deadline if Opts.Timeout is zero. To bound
	// the whole attempt, close the dialed connection when the context is
	// done before Connect returns.
	dialer := &closableDialer{inner: e.inst.Dialer}
	stop := context.AfterFunc(ctx, dialer.close)
	conn, err := tarantool.Connect(ctx, dialer, opts)
	if !stop() {
		// The context is done and the dialed connection is closed or is
		// being closed: the attempt has failed even if Connect succeeded.
		if err == nil {
			_ = conn.Close()
			err = fmt.Errorf("connect: %w", context.Cause(ctx))
		} else {
			err = fmt.Errorf("connect: %w: %w", context.Cause(ctx), err)
		}
	}
	if err != nil {
		return nil, nil, err
	}

	p.mu.Lock()
	e.liveConn = conn
	p.mu.Unlock()
	return conn, notify, nil
}

// serve keeps a connection until it fails, the pool is parked or the
// endpoint stops. wasReady reports whether the instance became ready.
func (p *Pool[M]) serve(e *endpoint[M], conn *tarantool.Connection,
	notify <-chan tarantool.ConnEvent) (reason exitReason, wasReady bool) {
	closeConn := func(graceful bool) {
		if graceful {
			_ = conn.CloseGraceful()
		} else {
			_ = conn.Close()
		}
		p.mu.Lock()
		if e.liveConn == conn {
			e.liveConn = nil
		}
		p.mu.Unlock()
	}

	if p.opts.OnConnect != nil {
		if err := p.opts.OnConnect(e.ctx, e.inst.Name, conn); err != nil {
			closeConn(false)
			p.markDown(e, err)
			return exitFail, false
		}
	}

	// The monitor makes the instance ready with its first status. It is
	// stopped and waited for on every exit, after the connection is closed:
	// a monitor stuck in a request is released by the close.
	mv := p.newMonitorView(e, conn)
	monitorCtx, stopMonitor := context.WithCancel(e.ctx)
	monitorDone := make(chan error, 1)
	monitorExited := false
	go func() { monitorDone <- p.opts.Monitor.Run(monitorCtx, mv) }()
	defer func() {
		stopMonitor()
		if !monitorExited {
			// The instance is leaving: the result of the monitor does not
			// matter anymore.
			_ = <-monitorDone
		}
	}()
	// leave detaches the monitor before the instance leaves the ready
	// state, so a late status does not make it ready again.
	leave := func() bool {
		ready := mv.retire()
		stopMonitor()
		return ready
	}
	// Runs after the connection is closed: deferred calls run in reverse
	// order.
	defer p.unwatchAll(conn)

	ticker := time.NewTicker(p.opts.CheckInterval)
	defer ticker.Stop()

	// cause is the reason of the close reported by a Closed or Disconnected
	// event of the connection. closedErr drains the pending events and
	// returns the error for the closed connection with the cause, if any.
	var cause error
	record := func(ev tarantool.ConnEvent) {
		if ev.Err != nil {
			cause = ev.Err
		}
	}
	closedErr := func() error {
		for {
			select {
			case ev := <-notify:
				record(ev)
				continue
			default:
			}
			break
		}
		if cause == nil {
			return errConnectionClosed
		}
		return fmt.Errorf("%w: %w", errConnectionClosed, cause)
	}

	// stop closes the connection when the endpoint is removed or the pool
	// is closed. Remove, Close and Shutdown set graceful before they cancel
	// the context, so it is read here, after the cancellation is seen.
	stop := func() (exitReason, bool) {
		leave()
		p.mu.Lock()
		graceful := e.graceful
		p.detachLocked(e, HealthDown, errConnectionClosed, 0)
		p.mu.Unlock()
		closeConn(graceful)
		return exitStop, true
	}

	// fail makes the instance down and closes the connection. A failure
	// seen after the endpoint is stopped is caused by the stop: Close
	// closes the connection right after it cancels the context, and the
	// loop may see the closed connection first. It is not an outage.
	fail := func(err error) (exitReason, bool) {
		if e.ctx.Err() != nil {
			return stop()
		}
		ready := leave()
		p.markDown(e, err)
		closeConn(false)
		return exitFail, ready
	}

	for {
		p.mu.Lock()
		state, changed := p.state, p.stateCh
		p.mu.Unlock()

		if state == stateParked {
			ready := leave()
			if !monitorExited {
				// Deactivate returns when every instance is parked: the
				// monitor must have stopped by then. Run returns soon after
				// its context is canceled, so it is waited for before the
				// graceful close, which may take long.
				_ = <-monitorDone
				monitorExited = true
			}
			p.mu.Lock()
			p.detachLocked(e, HealthParked, nil, EventParked)
			p.mu.Unlock()
			closeConn(true)
			return exitPark, ready
		}

		select {
		case <-e.ctx.Done():
			return stop()
		case <-changed:
		case err := <-monitorDone:
			monitorExited = true
			if err == nil {
				err = errMonitorStopped
			}
			return fail(err)
		case ev := <-notify:
			record(ev)
			if conn.ClosedNow() {
				return fail(closedErr())
			}
		case <-ticker.C:
			if conn.ClosedNow() {
				return fail(closedErr())
			}
		case <-e.rewatch:
			p.syncWatchers(e, conn)
		}
	}
}

// newMonitorView creates the view of the connection for the monitor.
func (p *Pool[M]) newMonitorView(e *endpoint[M], conn *tarantool.Connection) *monitorView[M] {
	attrs := []any{slog.String(LogKeyInstance, e.inst.Name)}
	if addr := conn.Addr(); addr != nil {
		attrs = append(attrs, slog.String(LogKeyAddress, addr.String()))
	}
	return &monitorView[M]{p: p, e: e, conn: conn, log: p.log.With(attrs...)}
}

// pause sleeps before the next attempt. It returns false if the endpoint
// must stop and wakes up early if the pool state changes.
func (p *Pool[M]) pause(e *endpoint[M], failures int) bool {
	p.mu.Lock()
	changed := p.stateCh
	p.mu.Unlock()

	timer := time.NewTimer(p.opts.Reconnect.Next(failures))
	defer timer.Stop()

	select {
	case <-timer.C:
	case <-changed:
	case <-e.ctx.Done():
		return false
	}
	return true
}

//
// State transitions. All of them except a repeated failure publish a new
// view. The transitions of a ready instance reported by its monitor are in
// monitor.go.
//

func (e *endpoint[M]) setErr(err error) {
	if err == nil {
		e.err.Store(nil)
		return
	}
	e.err.Store(&err)
}

func (e *endpoint[M]) lastErr() error {
	if err := e.err.Load(); err != nil {
		return *err
	}
	return nil
}

// syncLocked copies the values read on demand into the published state.
func (e *endpoint[M]) syncLocked() {
	if lat := time.Duration(e.checkLatency.Load()); lat > 0 {
		e.st.CheckLatency = lat
	}
	e.st.Attempts = e.attempts.Load()
	e.st.Failures = e.failures.Load()
	e.st.Err = e.lastErr()
}

// updateLocked changes the endpoint state, publishes a view and emits an
// event of the kind if it is not zero. fn may change the values read on
// demand as well: the event has them before and after fn.
func (p *Pool[M]) updateLocked(e *endpoint[M], kind EventKind, fn func(st *InstanceState[M])) {
	e.syncLocked()
	old := e.st
	fn(&e.st)
	e.syncLocked()
	if e.st.Health != old.Health || e.st.Role != old.Role {
		e.st.Since = time.Now()
	}
	if e.removed {
		return
	}
	p.publishLocked()
	if kind != 0 {
		p.emitLocked(Event[M]{Name: e.inst.Name, Kind: kind, Old: old, New: e.st})
		p.logEventLocked(e, kind, old)
	}
}

// logAttrs returns the attributes that identify the endpoint in logs.
func (e *endpoint[M]) logAttrs(attrs ...slog.Attr) []any {
	out := make([]any, 0, 2+len(attrs))
	out = append(out, slog.String(LogKeyInstance, e.inst.Name))
	if e.addr != "" {
		out = append(out, slog.String(LogKeyAddress, e.addr))
	}
	for _, a := range attrs {
		out = append(out, a)
	}
	return out
}

// logEventLocked logs a change of the endpoint state that an operator needs
// to see.
func (p *Pool[M]) logEventLocked(e *endpoint[M], kind EventKind, old InstanceState[M]) {
	st := e.st
	switch kind {
	case EventReady:
		if old.Health == HealthDown {
			p.log.Info(LogMsgInstanceRecovered, e.logAttrs(
				slog.String(LogKeyRole, st.Role.String()),
				slog.Duration(LogKeyDowntime, st.Since.Sub(old.Since)),
				slog.Uint64(LogKeyFailures, uint64(old.Failures)))...)
		} else {
			p.log.Debug(LogMsgInstanceReady,
				e.logAttrs(slog.String(LogKeyRole, st.Role.String()))...)
		}
	case EventRoleChanged:
		p.log.Info(LogMsgRoleChanged, e.logAttrs(
			slog.String(LogKeyRole, st.Role.String()),
			slog.String(LogKeyOldRole, old.Role.String()))...)
	case EventDown:
		p.log.Warn(LogMsgInstanceDown, e.logAttrs(slog.Any(LogKeyError, st.Err))...)
	// Fencing is logged by the monitor that fences: it knows whether a
	// fencing starts a series or goes on with it.
	default:
	}
}

// detachLocked stops routing requests to the endpoint.
func (p *Pool[M]) detachLocked(e *endpoint[M], health Health, err error, kind EventKind) {
	e.conn = nil
	p.updateLocked(e, kind, func(st *InstanceState[M]) {
		e.setErr(err)
		clearFence(st)
		st.Health = health
		st.Role = RoleUnknown
	})
}

func (p *Pool[M]) markDown(e *endpoint[M], err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if e.st.Health == HealthDown {
		// Nothing readers need to see in a new view: the counters and the
		// error are read on demand.
		e.failures.Add(1)
		e.setErr(err)
		p.log.Debug(LogMsgInstanceStillDown, e.logAttrs(
			slog.Uint64(LogKeyFailures, uint64(e.failures.Load())),
			slog.Any(LogKeyError, err))...)
		return
	}

	e.conn = nil
	p.updateLocked(e, EventDown, func(st *InstanceState[M]) {
		e.failures.Add(1)
		e.setErr(err)
		clearFence(st)
		st.Health = HealthDown
		st.Role = RoleUnknown
	})
}

// markReadyLocked makes the endpoint ready with the connection and the first
// status reported by its monitor.
func (p *Pool[M]) markReadyLocked(e *endpoint[M], conn *tarantool.Connection, s Status) {
	e.conn = conn
	if addr := conn.Addr(); addr != nil {
		e.addr = addr.String()
	}
	p.updateLocked(e, EventReady, func(st *InstanceState[M]) {
		e.failures.Store(0)
		e.setErr(nil)
		st.Health = HealthReady
		st.Role = s.Role
		st.ConnectedAt = time.Now()
		st.CheckLatency = s.Latency
		st.Server = ServerInfo{Protocol: conn.ProtocolInfo()}
		applyFence(e, st, s)
	})
}

// clearFence drops the fence together with the connection. It is called from
// the update function of a state change.
func clearFence[M any](st *InstanceState[M]) {
	st.Fenced = false
	st.FencedUntil = time.Time{}
}

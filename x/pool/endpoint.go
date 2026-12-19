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

	role, latency, err := p.detect(e, conn)
	if err != nil {
		closeConn(false)
		p.markDown(e, err)
		return exitFail, false
	}
	// An instance that rejects requests is ready but fenced from the start,
	// so not a single request is sent to it.
	p.markReady(e, conn, role, latency, p.probe(e, conn))
	p.syncWatchers(e, conn)
	// Runs after the connection is closed: deferred calls run in reverse
	// order.
	defer p.unwatchAll(conn)

	if w, ok := p.opts.Detector.(RoleWatcher); ok {
		stopWatch, err := w.WatchRole(conn, func(role Role, err error) {
			p.onPushedRole(e, conn, role, err)
		})
		switch {
		case errors.Is(err, ErrWatchUnsupported):
		case err != nil:
			p.log.Warn(LogMsgWatchRoleFailed,
				slog.String(LogKeyInstance, e.inst.Name), slog.Any(LogKeyError, err))
		default:
			defer stopWatch()
		}
	}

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
		p.mu.Lock()
		graceful := e.graceful
		p.detachLocked(e, HealthDown, errConnectionClosed, 0)
		p.mu.Unlock()
		closeConn(graceful)
		return exitStop, true
	}

	// check runs a role check. It returns false with the reason to exit if
	// the endpoint must leave the serve loop.
	check := func() (exitReason, bool) {
		p.mu.Lock()
		seq := e.pushSeq
		p.mu.Unlock()

		role, latency, err := p.detect(e, conn)
		if err != nil {
			if e.ctx.Err() != nil {
				// The check is interrupted by the stop of the endpoint,
				// it has not failed by itself.
				reason, _ := stop()
				return reason, false
			}
			p.markDown(e, err)
			closeConn(false)
			return exitFail, false
		}
		if p.setRole(e, conn, role, latency, seq) {
			p.syncWatchers(e, conn)
		}
		return 0, true
	}

	for {
		p.mu.Lock()
		state, changed := p.state, p.stateCh
		p.mu.Unlock()

		if state == stateParked {
			p.mu.Lock()
			p.detachLocked(e, HealthParked, nil, EventParked)
			p.mu.Unlock()
			closeConn(true)
			return exitPark, true
		}

		select {
		case <-e.ctx.Done():
			return stop()
		case <-changed:
		case ev := <-notify:
			record(ev)
			if conn.ClosedNow() {
				p.markDown(e, closedErr())
				closeConn(false)
				return exitFail, true
			}
		case <-ticker.C:
			if conn.ClosedNow() {
				p.markDown(e, closedErr())
				closeConn(false)
				return exitFail, true
			}
			if reason, ok := check(); !ok {
				return reason, true
			}
		case <-e.refresh:
			if reason, ok := check(); !ok {
				return reason, true
			}
		case <-e.rewatch:
			p.syncWatchers(e, conn)
		}
	}
}

// detect runs a role check limited by Opts.CheckTimeout. It is never called
// with the pool lock held.
func (p *Pool[M]) detect(e *endpoint[M], conn *tarantool.Connection) (Role, time.Duration, error) {
	ctx, cancel := context.WithTimeout(e.ctx, p.opts.CheckTimeout)
	defer cancel()

	start := time.Now()
	role, err := p.opts.Detector.Detect(ctx, conn)
	return role, time.Since(start), err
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

func (p *Pool[M]) onPushedRole(e *endpoint[M], conn *tarantool.Connection, role Role, err error) {
	if err != nil {
		// For example, the instance is not running anymore: let the serve
		// loop recheck it and decide.
		select {
		case e.refresh <- struct{}{}:
		default:
		}
		return
	}

	p.mu.Lock()
	var changed bool
	if e.conn == conn {
		e.pushSeq++
		changed = e.st.Role != role
		if changed {
			p.updateLocked(e, EventRoleChanged, func(st *InstanceState[M]) { st.Role = role })
		}
	}
	p.mu.Unlock()

	if changed {
		// Watchers must not be registered from a watch callback of the
		// same connection: let the serve loop do it.
		select {
		case e.rewatch <- struct{}{}:
		default:
		}
	}
}

//
// State transitions. All of them except a repeated failure publish a new
// view. Fencing is in fence.go.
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
		if st.Fenced {
			p.logFenceEventLocked(e, EventFenced)
		}
	case EventRoleChanged:
		p.log.Info(LogMsgRoleChanged, e.logAttrs(
			slog.String(LogKeyRole, st.Role.String()),
			slog.String(LogKeyOldRole, old.Role.String()))...)
	case EventDown:
		p.log.Warn(LogMsgInstanceDown, e.logAttrs(slog.Any(LogKeyError, st.Err))...)
	case EventFenced, EventUnfenced:
		p.logFenceEventLocked(e, kind)
	default:
	}
}

// detachLocked stops routing requests to the endpoint.
func (p *Pool[M]) detachLocked(e *endpoint[M], health Health, err error, kind EventKind) {
	e.conn = nil
	p.updateLocked(e, kind, func(st *InstanceState[M]) {
		e.setErr(err)
		e.clearFence(st)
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
		e.clearFence(st)
		st.Health = HealthDown
		st.Role = RoleUnknown
	})
}

// markReady makes the endpoint ready with the connection. A non-nil fenceErr
// fences it at once.
func (p *Pool[M]) markReady(e *endpoint[M], conn *tarantool.Connection, role Role,
	latency time.Duration, fenceErr error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	e.conn = conn
	if addr := conn.Addr(); addr != nil {
		e.addr = addr.String()
	}
	e.checkLatency.Store(int64(latency))
	p.updateLocked(e, EventReady, func(st *InstanceState[M]) {
		e.failures.Store(0)
		e.setErr(nil)
		e.clearFence(st)
		st.Health = HealthReady
		st.Role = role
		st.ConnectedAt = time.Now()
		st.CheckLatency = latency
		st.Server = ServerInfo{Protocol: conn.ProtocolInfo()}
		if fenceErr != nil {
			p.armFenceLocked(e, conn, fenceErr, st)
		}
	})
}

// setRole updates the role after a periodic check that started when the
// push counter was seq. It reports whether the role has changed. A push
// received during the check is newer than its result, so the result is
// dropped.
func (p *Pool[M]) setRole(e *endpoint[M], conn *tarantool.Connection, role Role,
	latency time.Duration, seq uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if e.conn != conn {
		return false
	}
	e.checkLatency.Store(int64(latency))
	if e.pushSeq != seq || e.st.Role == role {
		// Nothing readers need to see in a new view.
		return false
	}
	p.updateLocked(e, EventRoleChanged, func(st *InstanceState[M]) {
		st.Role = role
		st.CheckLatency = latency
	})
	return true
}

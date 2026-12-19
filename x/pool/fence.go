package pool

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/tarantool/go-tarantool/v3"
)

// do sends the request to the connection of the endpoint. With fencing on,
// the future is wrapped to pass the result of the request to the pool.
func (p *Pool[M]) do(e *endpoint[M], conn *tarantool.Connection,
	req tarantool.Request) tarantool.Future {
	fut := conn.Do(req)
	if p.opts.Fence.IsFenced == nil {
		return fut
	}
	return &fenceFuture[M]{Future: fut, pool: p, e: e, conn: conn}
}

// doer returns a tarantool.Doer that sends requests to the connection of the
// endpoint, as do does.
func (p *Pool[M]) doer(e *endpoint[M], conn *tarantool.Connection) tarantool.Doer {
	if p.opts.Fence.IsFenced == nil {
		return conn
	}
	return fenceDoer[M]{pool: p, e: e, conn: conn}
}

type fenceDoer[M any] struct {
	pool *Pool[M]
	e    *endpoint[M]
	conn *tarantool.Connection
}

func (d fenceDoer[M]) Do(req tarantool.Request) tarantool.Future {
	return d.pool.do(d.e, d.conn, req)
}

// fenceFuture passes the result of a request to the pool once, when it is
// read. A result that is never read is not seen by the pool.
type fenceFuture[M any] struct {
	tarantool.Future

	pool    *Pool[M]
	e       *endpoint[M]
	conn    *tarantool.Connection
	checked atomic.Bool
}

func (f *fenceFuture[M]) Get() ([]any, error) {
	data, err := f.Future.Get()
	f.check(err)
	return data, err
}

func (f *fenceFuture[M]) GetTyped(result any) error {
	err := f.Future.GetTyped(result)
	f.check(err)
	return err
}

// GetResponse returns the error of Tarantool inside the response, so it is
// decoded from the response for the check.
func (f *fenceFuture[M]) GetResponse() (tarantool.Response, error) {
	resp, err := f.Future.GetResponse()
	checkErr := err
	if err == nil && resp != nil && resp.Header().Error != tarantool.ErrorNo {
		_, checkErr = resp.Decode()
	}
	f.check(checkErr)
	return resp, err
}

func (f *fenceFuture[M]) check(err error) {
	if f.checked.CompareAndSwap(false, true) {
		f.pool.observe(f.e, f.conn, err)
	}
}

// observe takes the result of a request sent to the connection of the
// endpoint into account.
func (p *Pool[M]) observe(e *endpoint[M], conn *tarantool.Connection, err error) {
	switch {
	case err == nil:
		// The fast path of a request: no lock unless a series of fencings
		// is going on.
		if e.fences.Load() != 0 {
			p.endFences(e, conn)
		}
	case p.opts.Fence.IsFenced(err):
		p.fence(e, conn, err)
	}
}

// fence fences the ready endpoint after a request to the connection has
// failed with the error.
func (p *Pool[M]) fence(e *endpoint[M], conn *tarantool.Connection, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if e.conn != conn || e.st.Health != HealthReady || e.st.Fenced {
		// The connection is not the current one, or the instance is fenced
		// already by a concurrent request.
		return
	}
	p.fenceLocked(e, conn, err, EventFenced)
}

// fenceLocked fences the endpoint and publishes the change.
func (p *Pool[M]) fenceLocked(e *endpoint[M], conn *tarantool.Connection, err error,
	kind EventKind) {
	p.updateLocked(e, kind, func(st *InstanceState[M]) {
		p.armFenceLocked(e, conn, err, st)
	})
}

// armFenceLocked fences the endpoint for the next pause of the series and
// arms the timer that ends the fence. It is called from the update function
// of a state change.
func (p *Pool[M]) armFenceLocked(e *endpoint[M], conn *tarantool.Connection, err error,
	st *InstanceState[M]) {
	n := e.fences.Add(1)
	d := p.opts.Fence.Backoff.Next(int(n))
	e.stopFenceTimer()
	seq := e.fenceSeq
	e.fenceTimer = time.AfterFunc(d, func() { p.fenceExpired(e, conn, seq) })
	e.setErr(err)
	st.Fenced = true
	st.FencedUntil = time.Now().Add(d)
}

// probe checks a new connection with Opts.Fence.Probe before it gets
// requests. It returns the error if it means that the instance is fenced.
func (p *Pool[M]) probe(e *endpoint[M], conn *tarantool.Connection) error {
	if p.opts.Fence.Probe == nil || p.opts.Fence.IsFenced == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(e.ctx, p.opts.CheckTimeout)
	defer cancel()
	if err := p.opts.Fence.Probe(ctx, conn); err != nil && p.opts.Fence.IsFenced(err) {
		return err
	}
	return nil
}

// fenceExpired ends the fence seq of the endpoint. With Probe the instance
// is checked first, and the fence is extended if it still rejects requests.
func (p *Pool[M]) fenceExpired(e *endpoint[M], conn *tarantool.Connection, seq uint64) {
	current := func() bool { return e.fenceSeq == seq && e.st.Fenced }

	p.mu.Lock()
	if !current() {
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()

	confirmed := false
	if probe := p.opts.Fence.Probe; probe != nil {
		ctx, cancel := context.WithTimeout(e.ctx, p.opts.CheckTimeout)
		err := probe(ctx, conn)
		cancel()
		if err != nil && p.opts.Fence.IsFenced(err) {
			p.mu.Lock()
			defer p.mu.Unlock()
			if current() {
				p.fenceLocked(e, conn, err, 0)
				p.log.Debug(LogMsgInstanceStillFenced, e.logAttrs(
					slog.Duration(LogKeyFencedFor, time.Until(e.st.FencedUntil)),
					slog.Any(LogKeyError, err))...)
			}
			return
		}
		confirmed = err == nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if !current() {
		return
	}
	if confirmed {
		e.fences.Store(0)
	}
	e.stopFenceTimer()
	p.updateLocked(e, EventUnfenced, func(st *InstanceState[M]) {
		e.setErr(nil)
		st.Fenced = false
		st.FencedUntil = time.Time{}
	})
}

// endFences ends the series of fencings after a request to the connection
// has succeeded.
func (p *Pool[M]) endFences(e *endpoint[M], conn *tarantool.Connection) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// A request sent before the fence may succeed after it: it proves
	// nothing about the fenced instance.
	if e.conn != conn || e.st.Fenced || e.fences.Load() == 0 {
		return
	}
	e.fences.Store(0)
	p.log.Info(LogMsgInstanceUnfenced, e.logAttrs()...)
}

// stopFenceTimer stops the timer of the current fence, if any, and makes it
// stale.
func (e *endpoint[M]) stopFenceTimer() {
	if e.fenceTimer != nil {
		e.fenceTimer.Stop()
		e.fenceTimer = nil
	}
	e.fenceSeq++
}

// clearFence drops the fence and the series of fencings together with the
// connection. It is called from the update function of a state change.
func (e *endpoint[M]) clearFence(st *InstanceState[M]) {
	e.stopFenceTimer()
	e.fences.Store(0)
	st.Fenced = false
	st.FencedUntil = time.Time{}
}

// logFenceEventLocked logs a fencing or the end of a fence.
func (p *Pool[M]) logFenceEventLocked(e *endpoint[M], kind EventKind) {
	st := e.st
	switch kind {
	case EventFenced:
		attrs := e.logAttrs(
			slog.Duration(LogKeyFencedFor, time.Until(st.FencedUntil)),
			slog.Any(LogKeyError, st.Err))
		if e.fences.Load() > 1 {
			// The series goes on: only its first fencing is news.
			p.log.Debug(LogMsgInstanceStillFenced, attrs...)
		} else {
			p.log.Warn(LogMsgInstanceFenced, attrs...)
		}
	case EventUnfenced:
		if e.fences.Load() == 0 {
			// A probe has confirmed that the instance serves requests.
			p.log.Info(LogMsgInstanceUnfenced, e.logAttrs()...)
		} else {
			p.log.Debug(LogMsgInstanceFenceExpired, e.logAttrs()...)
		}
	default:
	}
}

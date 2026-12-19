package pool

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// fenceMonitor implements Opts.Fence on top of another monitor: it fences
// an instance whose requests fail with an error of FenceOpts.IsFenced. The
// role comes from the inner monitor; the instance is fenced if either of
// them fences it.
type fenceMonitor struct {
	inner   Monitor
	opts    FenceOpts
	timeout time.Duration
}

var _ Monitor = (*fenceMonitor)(nil)

// fenceRun is the state of fencing of a single connection.
type fenceRun struct {
	m *fenceMonitor
	v MonitorView
	// ctx is the context of Run. It is canceled when the connection leaves
	// the pool: a result read later, for example after Shutdown, does not
	// fence the instance or end a series, and is not logged.
	ctx context.Context
	// wake asks the loop of Run to arm the timer for the current fence.
	wake chan struct{}
	// fences counts the fencings in a row. A request that succeeds reads it
	// without the lock to reset the series, so it is atomic.
	fences atomic.Uint32

	// mu guards the fields below. It is taken before the pool lock: Set is
	// called with it held, so merged statuses reach the pool in order.
	mu sync.Mutex
	// inner is the last status of the inner monitor, valid if known.
	inner Status
	known bool
	// fenced, until and err describe the fence set by the errors.
	fenced bool
	until  time.Time
	err    error
	// gen changes when a fence is set or cleared, so an expiration of an
	// old fence does nothing.
	gen uint64
}

func (m *fenceMonitor) Run(ctx context.Context, v MonitorView) error {
	r := &fenceRun{m: m, v: v, ctx: ctx, wake: make(chan struct{}, 1)}

	// An instance that rejects requests is ready but fenced from the start,
	// so not a single request is sent to it.
	if err := r.probe(ctx); m.isFenced(err) {
		r.mu.Lock()
		r.armLocked(err)
		r.logFenceLocked()
		r.mu.Unlock()
	}
	v.ObserveResults(r.observe)

	innerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- m.inner.Run(innerCtx, fenceView{MonitorView: v, r: r}) }()

	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		select {
		case err := <-done:
			return err
		case <-r.wake:
			r.mu.Lock()
			fenced, until := r.fenced, r.until
			r.mu.Unlock()
			if fenced {
				timer.Reset(time.Until(until))
			}
		case <-timer.C:
			r.expire(innerCtx)
		}
	}
}

func (m *fenceMonitor) isFenced(err error) bool {
	return err != nil && m.opts.IsFenced(err)
}

// probe checks the instance with FenceOpts.Probe, if any.
func (r *fenceRun) probe(ctx context.Context) error {
	if r.m.opts.Probe == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, r.m.timeout)
	defer cancel()
	return r.m.opts.Probe(ctx, r.v.Conn())
}

// observe takes the result of a request into account.
func (r *fenceRun) observe(err error) {
	switch {
	case err == nil:
		// The fast path of a request: no lock unless a series of fencings
		// is going on.
		if r.fences.Load() != 0 {
			r.endSeries()
		}
	case r.m.isFenced(err):
		r.fence(err)
	}
}

// fence fences the ready instance after a request has failed with the
// error.
func (r *fenceRun) fence(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.known || r.fenced || r.ctx.Err() != nil {
		// The instance is not ready yet, or it is fenced already by a
		// concurrent request, or the connection has left the pool and the
		// result is late.
		return
	}
	r.armLocked(err)
	r.pushLocked()
	r.logFenceLocked()
}

// armLocked fences the instance for the next pause of the series and asks
// the loop to arm the timer that ends the fence.
func (r *fenceRun) armLocked(err error) {
	n := r.fences.Add(1)
	r.fenced = true
	r.until = time.Now().Add(r.m.opts.Backoff.Next(int(n)))
	r.err = err
	r.gen++
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// expire ends the fence when its time is out. With Probe the instance is
// checked first, and the fence is extended if it still rejects requests.
// It runs in the loop of Run, so the pool waits for the probe on a close.
func (r *fenceRun) expire(ctx context.Context) {
	r.mu.Lock()
	fenced, gen := r.fenced, r.gen
	r.mu.Unlock()
	if !fenced {
		return
	}

	confirmed := false
	if r.m.opts.Probe != nil {
		err := r.probe(ctx)
		if ctx.Err() != nil {
			return
		}
		if r.m.isFenced(err) {
			r.mu.Lock()
			defer r.mu.Unlock()
			if r.gen == gen {
				r.armLocked(err)
				r.pushLocked()
				r.v.Logger().Debug(LogMsgInstanceStillFenced,
					slog.Duration(LogKeyFencedFor, time.Until(r.until)),
					slog.Any(LogKeyError, err))
			}
			return
		}
		confirmed = err == nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gen != gen {
		return
	}
	if confirmed {
		r.fences.Store(0)
	}
	r.fenced, r.until, r.err = false, time.Time{}, nil
	r.gen++
	r.pushLocked()
	if r.fences.Load() == 0 {
		// A probe has confirmed that the instance serves requests.
		r.v.Logger().Info(LogMsgInstanceUnfenced)
	} else {
		r.v.Logger().Debug(LogMsgInstanceFenceExpired)
	}
}

// endSeries ends the series of fencings after a request has succeeded.
func (r *fenceRun) endSeries() {
	r.mu.Lock()
	defer r.mu.Unlock()
	// A request sent before the fence may succeed after it: it proves
	// nothing about the fenced instance. A result read after the connection
	// has left the pool proves nothing either.
	if r.fenced || r.fences.Load() == 0 || r.ctx.Err() != nil {
		return
	}
	r.fences.Store(0)
	r.v.Logger().Info(LogMsgInstanceUnfenced)
}

// mergeLocked merges a status of the inner monitor with the fence set by
// the errors.
func (r *fenceRun) mergeLocked(s Status) Status {
	if !r.fenced {
		return s
	}
	if !s.Fenced || (!s.FencedUntil.IsZero() && r.until.After(s.FencedUntil)) {
		s.FencedUntil = r.until
	}
	if !s.Fenced || s.Err == nil {
		s.Err = r.err
	}
	s.Fenced = true
	return s
}

// pushLocked passes the merged status to the pool once the inner monitor
// has reported one.
func (r *fenceRun) pushLocked() {
	if !r.known {
		return
	}
	s := r.mergeLocked(r.inner)
	s.Latency = 0
	r.v.Set(s)
}

// logFenceLocked logs a fencing by an error.
func (r *fenceRun) logFenceLocked() {
	attrs := []any{
		slog.Duration(LogKeyFencedFor, time.Until(r.until)),
		slog.Any(LogKeyError, r.err),
	}
	if r.fences.Load() > 1 {
		// The series goes on: only its first fencing is news.
		r.v.Logger().Debug(LogMsgInstanceStillFenced, attrs...)
	} else {
		r.v.Logger().Warn(LogMsgInstanceFenced, attrs...)
	}
}

// fenceView is the view of the inner monitor: its statuses are merged with
// the fence set by the errors.
type fenceView struct {
	MonitorView

	r *fenceRun
}

func (v fenceView) Set(s Status) {
	r := v.r
	r.mu.Lock()
	defer r.mu.Unlock()
	r.inner, r.known = s, true
	r.v.Set(r.mergeLocked(s))
}

// ObserveResults chains the observer of the inner monitor after the one of
// fencing.
func (v fenceView) ObserveResults(fn func(err error)) {
	r := v.r
	if fn == nil {
		r.v.ObserveResults(r.observe)
		return
	}
	r.v.ObserveResults(func(err error) {
		r.observe(err)
		fn(err)
	})
}

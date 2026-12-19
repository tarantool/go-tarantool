package pool

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
)

var (
	fmErrInner = errors.New("fenced by the monitor")
	fmErrFence = errors.New("fenced by an error")
)

// TestFenceMerge_Status checks the merge of a status of the inner monitor
// with the fence set by the errors: the instance is fenced if either source
// fences it, an indefinite fence of the monitor (a zero FencedUntil) wins
// over the time of the error fence, otherwise the later time wins, and the
// error of the monitor wins if it is set. The role and the latency of the
// inner status are kept.
func TestFenceMerge_Status(t *testing.T) {
	now := time.Now()
	early, late := now.Add(time.Minute), now.Add(time.Hour)

	cases := []struct {
		name string
		// inner is the status of the inner monitor.
		inner Status
		// errUntil is the end of the error fence, which is active if it is
		// not zero.
		errUntil time.Time

		wantFenced bool
		wantUntil  time.Time
		wantErr    error
	}{
		{
			name:  "no fence",
			inner: Status{},
		},
		{
			name:       "inner indefinite without an error",
			inner:      Status{Fenced: true},
			wantFenced: true,
		},
		{
			name:       "inner indefinite with an error",
			inner:      Status{Fenced: true, Err: fmErrInner},
			wantFenced: true,
			wantErr:    fmErrInner,
		},
		{
			name:       "inner timed with an error",
			inner:      Status{Fenced: true, FencedUntil: early, Err: fmErrInner},
			wantFenced: true,
			wantUntil:  early,
			wantErr:    fmErrInner,
		},
		{
			name:       "error fence only",
			inner:      Status{},
			errUntil:   early,
			wantFenced: true,
			wantUntil:  early,
			wantErr:    fmErrFence,
		},
		{
			name:       "error fence only, the inner fence fields are ignored",
			inner:      Status{FencedUntil: late, Err: fmErrInner},
			errUntil:   early,
			wantFenced: true,
			wantUntil:  early,
			wantErr:    fmErrFence,
		},
		{
			name:       "inner indefinite without an error and the error fence",
			inner:      Status{Fenced: true},
			errUntil:   late,
			wantFenced: true,
			wantErr:    fmErrFence,
		},
		{
			name:       "inner indefinite with an error and the error fence",
			inner:      Status{Fenced: true, Err: fmErrInner},
			errUntil:   late,
			wantFenced: true,
			wantErr:    fmErrInner,
		},
		{
			name:       "inner later without an error and the error fence",
			inner:      Status{Fenced: true, FencedUntil: late},
			errUntil:   early,
			wantFenced: true,
			wantUntil:  late,
			wantErr:    fmErrFence,
		},
		{
			name:       "inner later with an error and the error fence",
			inner:      Status{Fenced: true, FencedUntil: late, Err: fmErrInner},
			errUntil:   early,
			wantFenced: true,
			wantUntil:  late,
			wantErr:    fmErrInner,
		},
		{
			name:       "inner earlier without an error and the error fence",
			inner:      Status{Fenced: true, FencedUntil: early},
			errUntil:   late,
			wantFenced: true,
			wantUntil:  late,
			wantErr:    fmErrFence,
		},
		{
			name:       "inner earlier with an error and the error fence",
			inner:      Status{Fenced: true, FencedUntil: early, Err: fmErrInner},
			errUntil:   late,
			wantFenced: true,
			wantUntil:  late,
			wantErr:    fmErrInner,
		},
		{
			name:       "inner and the error fence end at the same time",
			inner:      Status{Fenced: true, FencedUntil: early, Err: fmErrInner},
			errUntil:   early,
			wantFenced: true,
			wantUntil:  early,
			wantErr:    fmErrInner,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &fenceRun{}
			if !tc.errUntil.IsZero() {
				r.fenced, r.until, r.err = true, tc.errUntil, fmErrFence
			}
			inner := tc.inner
			inner.Role = RoleReplica
			inner.Latency = time.Millisecond

			got := r.mergeLocked(inner)

			assert.Equal(t, tc.wantFenced, got.Fenced)
			if tc.wantFenced {
				// The pool ignores FencedUntil and Err of a status that is
				// not fenced, so they matter only for a fenced one.
				assert.True(t, tc.wantUntil.Equal(got.FencedUntil),
					"FencedUntil: want %v, got %v", tc.wantUntil, got.FencedUntil)
				assert.Equal(t, tc.wantErr, got.Err)
			}
			assert.Equal(t, RoleReplica, got.Role)
			assert.Equal(t, time.Millisecond, got.Latency)

			// The merge does not change the error fence.
			assert.Equal(t, !tc.errUntil.IsZero(), r.fenced)
			assert.True(t, tc.errUntil.Equal(r.until))
		})
	}
}

// fmView is a MonitorView that keeps the statuses passed to the pool.
type fmView struct {
	mu   sync.Mutex
	sets []Status
}

func (v *fmView) Name() string                   { return "a" }
func (v *fmView) Conn() *tarantool.Connection    { return nil }
func (v *fmView) Refresh() <-chan struct{}       { return nil }
func (v *fmView) ObserveResults(func(err error)) {}
func (v *fmView) Logger() *slog.Logger           { return slog.New(slog.DiscardHandler) }

func (v *fmView) Set(s Status) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.sets = append(v.sets, s)
}

// last returns the last status passed to the pool.
func (v *fmView) last(t *testing.T) Status {
	t.Helper()
	v.mu.Lock()
	defer v.mu.Unlock()
	require.NotEmpty(t, v.sets)
	return v.sets[len(v.sets)-1]
}

// fmNewRun returns the fencing state of a connection with the view and an
// error fence of an hour.
func fmNewRun(v MonitorView) (*fenceRun, fenceView) {
	m := &fenceMonitor{opts: FenceOpts{
		IsFenced: func(err error) bool { return errors.Is(err, fmErrFence) },
		Backoff:  ExponentialBackoff{Min: time.Hour, Max: time.Hour},
	}}
	r := &fenceRun{m: m, v: v, ctx: context.Background(), wake: make(chan struct{}, 1)}
	return r, fenceView{MonitorView: v, r: r}
}

// TestFenceMerge_SourcesEndIndependently checks that each source of a fence
// ends only its own fence: the fence of the monitor ending keeps the error
// fence, and the error fence expiring keeps the fence of the monitor,
// because the last status of the monitor is kept as is, not merged.
func TestFenceMerge_SourcesEndIndependently(t *testing.T) {
	t.Run("monitor ends first", func(t *testing.T) {
		view := &fmView{}
		r, fv := fmNewRun(view)

		fv.Set(Status{Role: RoleReplica})
		require.False(t, view.last(t).Fenced)

		start := time.Now()
		r.observe(fmErrFence)
		s := view.last(t)
		require.True(t, s.Fenced)
		require.ErrorIs(t, s.Err, fmErrFence)
		assert.WithinDuration(t, start.Add(time.Hour), s.FencedUntil, time.Minute)
		errUntil := s.FencedUntil

		fv.Set(Status{Role: RoleReplica, Fenced: true, Err: fmErrInner})
		s = view.last(t)
		require.True(t, s.Fenced)
		assert.True(t, s.FencedUntil.IsZero(), "the indefinite fence wins")
		require.ErrorIs(t, s.Err, fmErrInner)

		fv.Set(Status{Role: RoleReplica})
		s = view.last(t)
		require.True(t, s.Fenced, "the error fence is still active")
		assert.True(t, errUntil.Equal(s.FencedUntil))
		require.ErrorIs(t, s.Err, fmErrFence)

		r.expire(context.Background())
		s = view.last(t)
		assert.False(t, s.Fenced)
		assert.Equal(t, RoleReplica, s.Role)
	})

	t.Run("error fence expires first", func(t *testing.T) {
		view := &fmView{}
		r, fv := fmNewRun(view)

		innerUntil := time.Now().Add(2 * time.Hour)
		fv.Set(Status{Role: RoleReplica, Fenced: true, FencedUntil: innerUntil,
			Err: fmErrInner})
		r.observe(fmErrFence)
		s := view.last(t)
		require.True(t, s.Fenced)
		assert.True(t, innerUntil.Equal(s.FencedUntil), "the later time wins")
		require.ErrorIs(t, s.Err, fmErrInner)

		r.expire(context.Background())
		s = view.last(t)
		require.True(t, s.Fenced, "the monitor still fences")
		assert.True(t, innerUntil.Equal(s.FencedUntil))
		require.ErrorIs(t, s.Err, fmErrInner)

		fv.Set(Status{Role: RoleReplica})
		assert.False(t, view.last(t).Fenced)
	})
}

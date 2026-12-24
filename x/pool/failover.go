package pool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"
)

const defaultRetryAfter = 5 * time.Second

// FailoverOpts configures a FailoverSource.
type FailoverOpts struct {
	// IsPassive reports whether a cluster is passive by the summary of its
	// pool. By default a cluster is passive when most of its ready
	// instances are fenced: a single instance that has lost its
	// coordinator does not make its cluster passive.
	IsPassive func(Summary) bool
	// RetryAfter is the time during which a cluster that has been found
	// passive is not made active automatically, and during which a cluster
	// made active by Set is not left automatically. It bounds how often the
	// source moves while all clusters are passive, for example in the
	// middle of a switchover. 5 seconds by default.
	RetryAfter time.Duration
	// Logger receives the logs of the source. Logs are discarded by
	// default.
	Logger *slog.Logger
}

// FailoverSource is an ActiveSource over pools of clusters for the case when
// the clusters themselves decide whether they serve requests, and the
// application learns it only from the errors of requests, for example
// geo-replicated clusters where a passive one rejects both reads and
// writes.
//
// The pools fence the instances that reject requests, see Opts.Fence: the
// pools must be configured with it. The source makes another cluster active
// only when the active one is passive as a whole, see FailoverOpts.IsPassive,
// and tries the clusters in the order given to NewFailoverSource. A cluster
// that has been found passive is not tried again for RetryAfter; if every
// cluster is passive, none is active until RetryAfter passes. So the source
// does not bounce between clusters while none of them serves requests.
//
// An operator can make any cluster active, or none, at any time by Set, for
// example from an HTTP handler.
//
// Safety is the business of the clusters: they must reject the requests
// they cannot serve. Application instances decide independently, so for a
// moment one of them may send requests to the previous cluster and another
// one to the next.
type FailoverSource[M any] struct {
	pools map[string]*Pool[M]
	order []string
	opts  FailoverOpts
	log   *slog.Logger
	wake  chan struct{}

	mu     sync.Mutex
	active string
	// last is the cluster that was active before none, to try the next
	// one after it.
	last string
	// auto is false after Set(""): an operator has decided that no cluster
	// is active, and the source does not pick one by itself.
	auto bool
	// setAt is the time of the last Set.
	setAt time.Time
	// failedAt is the time when a cluster was found passive.
	failedAt map[string]time.Time
	changed  chan struct{}
}

var _ ActiveSource = (*FailoverSource[struct{}])(nil)

// NewFailoverSource creates a source over the named pools, which must be
// non-nil. order is the order of failover; nil means the names in lexical
// order. active is the initial active cluster, an empty name means none.
func NewFailoverSource[M any](pools map[string]*Pool[M], order []string, active string,
	opts FailoverOpts) (*FailoverSource[M], error) {
	if len(pools) == 0 {
		return nil, errors.New("pool: failover source without pools")
	}
	if order == nil {
		order = slices.Sorted(maps.Keys(pools))
	}
	if len(order) != len(pools) {
		return nil, errors.New("pool: the failover order must list every pool once")
	}
	for i, name := range order {
		p, ok := pools[name]
		if !ok || slices.Contains(order[:i], name) {
			return nil, errors.New("pool: the failover order must list every pool once")
		}
		if p == nil {
			return nil, fmt.Errorf("%w: %q", ErrUnknownTarget, name)
		}
	}
	if active != "" && pools[active] == nil {
		return nil, fmt.Errorf("%w: %q", ErrUnknownTarget, active)
	}
	if opts.IsPassive == nil {
		opts.IsPassive = MostFenced
	}
	if opts.RetryAfter <= 0 {
		opts.RetryAfter = defaultRetryAfter
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	} else {
		logger = logger.WithGroup("tarantool.xpool.failover")
	}
	return &FailoverSource[M]{
		pools:    maps.Clone(pools),
		order:    slices.Clone(order),
		opts:     opts,
		log:      logger,
		wake:     make(chan struct{}, 1),
		active:   active,
		last:     active,
		auto:     true,
		failedAt: make(map[string]time.Time, len(pools)),
		changed:  make(chan struct{}),
	}, nil
}

// MostFenced reports whether most of the ready instances are fenced. It is
// the default FailoverOpts.IsPassive.
func MostFenced(s Summary) bool {
	return s.Fenced > 0 && 2*s.Fenced > s.Ready
}

// Set makes the named cluster active; an empty name means none. It works at
// any time, forgets the clusters found passive, and the cluster is not left
// automatically for RetryAfter. After Set("") the source does not make a
// cluster active by itself until the next successful Set. An unknown name
// returns ErrUnknownTarget without changing the state of the source.
func (s *FailoverSource[M]) Set(active string) error {
	if active != "" && s.pools[active] == nil {
		return fmt.Errorf("%w: %q", ErrUnknownTarget, active)
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	clear(s.failedAt)
	s.auto = active != ""
	s.setAt = time.Now()
	if active != "" {
		s.last = active
	}
	s.setLocked(active)
	return nil
}

// Active returns the active cluster, empty if there is none.
func (s *FailoverSource[M]) Active() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active
}

func (s *FailoverSource[M]) setLocked(active string) {
	if s.active == active {
		return
	}
	s.active = active
	close(s.changed)
	s.changed = make(chan struct{})
}

// Watch reports the active cluster until ctx is done. It follows the state
// of the pools while it runs.
func (s *FailoverSource[M]) Watch(ctx context.Context, update func(string, bool)) error {
	for _, p := range s.pools {
		cancel := p.Subscribe(func(Event[M]) { s.Recheck() })
		defer cancel()
	}
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()

	reported, first := "", true
	for {
		s.mu.Lock()
		next := s.evaluateLocked(time.Now())
		active, changed := s.active, s.changed
		s.mu.Unlock()

		// Every report makes the switch start over a transition in
		// progress, so only changes are reported.
		if first || active != reported {
			update(active, active != "")
			reported, first = active, false
		}
		if !next.IsZero() {
			timer.Reset(time.Until(next))
		}

		select {
		case <-changed:
		case <-s.wake:
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
		timer.Stop()
	}
}

// Recheck makes the source check the clusters immediately.
func (s *FailoverSource[M]) Recheck() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// evaluateLocked moves away from a passive active cluster and leaves none
// when a cluster may be tried again. It returns the time of the next check
// that does not depend on pool events, or zero.
func (s *FailoverSource[M]) evaluateLocked(now time.Time) time.Time {
	if s.active != "" {
		summary := s.pools[s.active].Summary()
		if !s.opts.IsPassive(summary) {
			return time.Time{}
		}
		if held := s.setAt.Add(s.opts.RetryAfter); now.Before(held) {
			return held
		}
		s.log.Warn(LogMsgFailoverPassive, slog.String(LogKeyTarget, s.active),
			slog.Int(LogKeyFenced, summary.Fenced), slog.Int(LogKeyReady, summary.Ready))
		s.failedAt[s.active] = now
		s.last = s.active
		s.setLocked(s.pickLocked(now))
		if s.active == "" {
			s.log.Error(LogMsgFailoverNoTarget)
		}
	} else if s.auto {
		s.setLocked(s.pickLocked(now))
	}

	if s.active != "" || !s.auto {
		return time.Time{}
	}
	// None is active: wake up when the first cluster may be tried again.
	var next time.Time
	for _, at := range s.failedAt {
		if retry := at.Add(s.opts.RetryAfter); next.IsZero() || retry.Before(next) {
			next = retry
		}
	}
	return next
}

// pickLocked returns the first cluster after the last active one that has
// not been found passive for RetryAfter and is not passive now, or none.
func (s *FailoverSource[M]) pickLocked(now time.Time) string {
	start := slices.Index(s.order, s.last)
	for k := 1; k <= len(s.order); k++ {
		name := s.order[(start+k)%len(s.order)]
		if at, ok := s.failedAt[name]; ok && now.Sub(at) < s.opts.RetryAfter {
			continue
		}
		if s.opts.IsPassive(s.pools[name].Summary()) {
			s.failedAt[name] = now
			continue
		}
		delete(s.failedAt, name)
		return name
	}
	return ""
}

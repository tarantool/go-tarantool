package pool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultActivateTimeout = 30 * time.Second
	defaultDrainTimeout    = 10 * time.Second
	switchRetryDelay       = time.Second
)

// ActiveSource reports which target of a Switch is active. A Switch never
// decides it by itself: for example, for Tarantool Clusters Federation the
// source follows the federation status.
type ActiveSource interface {
	// Watch calls update with the current state and then on every change
	// until ctx is done. ok is false when no target is active.
	Watch(ctx context.Context, update func(active string, ok bool)) error
	// Recheck asks the source to check the state immediately.
	Recheck()
}

// SwitchSignaler is an optional interface of an ActiveSource. Switch.Do
// calls Recheck when a callback error is a switch signal, for example an
// error of a passive cluster.
type SwitchSignaler interface {
	// IsSwitchSignal reports whether the error means that the active
	// target may have changed.
	IsSwitchSignal(err error) bool
}

// ErrorReporter is an optional interface of an ActiveSource. Switch.Do and
// the requests of a GeoPool report the errors of calls to it together with
// the target that served the call, so the source may move the active target,
// for example away from a cluster that has become passive.
type ErrorReporter interface {
	// ReportError receives an error of a call to the target. It must not
	// block.
	ReportError(target string, err error)
}

// Switchable is an optional interface of a Switch target. Pool implements
// it; a vshard router or a crud client may implement it too.
type Switchable interface {
	// Activate prepares the target to serve requests.
	Activate(ctx context.Context) error
	// Deactivate parks the target after in-flight requests are done.
	Deactivate(ctx context.Context) error
}

var _ Switchable = (*Pool[struct{}])(nil)

// SwitchOpts configures a Switch.
type SwitchOpts[T any] struct {
	// Ready checks a target that does not implement Switchable before it
	// becomes active. It may be nil.
	Ready func(ctx context.Context, target T) error
	// ActivateTimeout limits activation of a target. 30 seconds by
	// default.
	ActivateTimeout time.Duration
	// DrainTimeout limits waiting for in-flight calls on the previous
	// target. 10 seconds by default.
	DrainTimeout time.Duration
	// WaitForActive makes Acquire and Do wait for an active target until
	// ctx expires instead of failing with ErrNoActiveCluster.
	WaitForActive bool
	// Logger receives switch logs. Logs are discarded by default.
	Logger *slog.Logger
}

// SwitchEvent describes a change of the active target.
type SwitchEvent struct {
	// From is the previous active target, empty if there was none.
	From string
	// To is the new active target, empty if there is none.
	To string
	// Err is an activation error. The switch stays without an active
	// target and retries while the source points to the target.
	Err error
}

// Switch routes calls to one active target out of several, for example to
// one of geo-replicated clusters.
//
// One goroutine, the coordinator, follows the source and is the only one
// that activates, publishes and parks targets. Leases are counted per
// target over all its generations; the last release of a target only wakes
// the coordinator.
//
// Experimental: see the package documentation.
type Switch[T any] struct {
	targets map[string]*switchTarget[T]
	src     ActiveSource
	opts    SwitchOpts[T]
	log     *slog.Logger

	cur atomic.Pointer[generation[T]]

	mu      sync.Mutex
	desired struct {
		name string
		ok   bool
		set  bool
		// rev changes on every update from the source. A transition
		// publishes its target only if rev has not changed since it
		// started.
		rev uint64
	}
	subs   map[uint64]func(SwitchEvent)
	subSeq uint64

	// wake is signaled on every source update.
	wake chan struct{}
	// released is signaled when a target loses its last lease.
	released chan struct{}

	closed atomic.Bool
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

// switchTarget is a target with its lease counter.
type switchTarget[T any] struct {
	name   string
	target T
	// leases counts calls that hold the target, over all its generations.
	leases atomic.Int64
	// parked is true only if the coordinator has parked the target and the
	// parking is confirmed: it is reset before every activation attempt and
	// set only after a successful Deactivate. Only the coordinator accesses
	// it.
	parked bool
	// parkRetryAt is the earliest time of the next parking attempt after a
	// failed one. Only the coordinator accesses it.
	parkRetryAt time.Time
}

// generation is a period when one target (or none) is active.
type generation[T any] struct {
	t       *switchTarget[T] // nil when no target is active
	closed  atomic.Bool
	changed chan struct{}
}

func newGeneration[T any](t *switchTarget[T]) *generation[T] {
	return &generation[T]{t: t, changed: make(chan struct{})}
}

func (g *generation[T]) name() string {
	if g.t == nil {
		return ""
	}
	return g.t.name
}

// NewSwitch creates a switch over the named targets and starts following
// the source. No target is active until the source reports one.
func NewSwitch[T any](targets map[string]T, src ActiveSource,
	opts SwitchOpts[T]) (*Switch[T], error) {
	if len(targets) == 0 {
		return nil, errors.New("pool: switch without targets")
	}
	if src == nil {
		return nil, errors.New("pool: switch without a source")
	}
	if opts.ActivateTimeout <= 0 {
		opts.ActivateTimeout = defaultActivateTimeout
	}
	if opts.DrainTimeout <= 0 {
		opts.DrainTimeout = defaultDrainTimeout
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	} else {
		logger = logger.WithGroup("tarantool.xpool.switch")
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Switch[T]{
		targets:  make(map[string]*switchTarget[T], len(targets)),
		src:      src,
		opts:     opts,
		log:      logger,
		subs:     make(map[uint64]func(SwitchEvent)),
		wake:     make(chan struct{}, 1),
		released: make(chan struct{}, 1),
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
	}
	for name, target := range targets {
		s.targets[name] = &switchTarget[T]{name: name, target: target}
	}
	s.cur.Store(newGeneration[T](nil))

	go s.watch()
	go s.loop()
	return s, nil
}

// Acquire returns the active target and a release function that must be
// called when the work with the target is done.
//
// The target stays usable until release: when the source moves to another
// target, the switch stops handing out this one, waits for its releases up
// to SwitchOpts.DrainTimeout before publishing the next target, and parks
// this one only after its last release, however long it takes.
func (s *Switch[T]) Acquire(ctx context.Context) (name string, target T, release func(),
	err error) {
	var zero T
	for {
		if s.closed.Load() {
			return "", zero, nil, ErrClosed
		}
		g := s.cur.Load()
		if g.t != nil {
			g.t.leases.Add(1)
			if !g.closed.Load() {
				t := g.t
				return t.name, t.target, sync.OnceFunc(func() { s.release(t) }), nil
			}
			s.release(g.t)
		} else if !s.opts.WaitForActive {
			return "", zero, nil, ErrNoActiveCluster
		}
		select {
		case <-g.changed:
		case <-ctx.Done():
			return "", zero, nil, ctx.Err()
		case <-s.done:
			return "", zero, nil, ErrClosed
		}
	}
}

func (s *Switch[T]) release(t *switchTarget[T]) {
	if t.leases.Add(-1) == 0 {
		select {
		case s.released <- struct{}{}:
		default:
		}
	}
}

// Do calls fn with the active target. If fn returns an error that the
// source recognizes as a switch signal, Do asks the source to recheck.
func (s *Switch[T]) Do(ctx context.Context, fn func(name string, target T) error) error {
	name, target, release, err := s.Acquire(ctx)
	if err != nil {
		return err
	}
	defer release()

	err = fn(name, target)
	s.report(name, err)
	return err
}

// reports tells whether the source wants the errors of calls.
func (s *Switch[T]) reports() bool {
	_, rep := s.src.(ErrorReporter)
	_, sig := s.src.(SwitchSignaler)
	return rep || sig
}

// report passes an error of a call to the target to the source.
func (s *Switch[T]) report(target string, err error) {
	if err == nil {
		return
	}
	if rep, ok := s.src.(ErrorReporter); ok {
		rep.ReportError(target, err)
	}
	if sig, ok := s.src.(SwitchSignaler); ok && sig.IsSwitchSignal(err) {
		s.src.Recheck()
	}
}

// Active returns the active target name.
func (s *Switch[T]) Active() (string, bool) {
	g := s.cur.Load()
	return g.name(), g.t != nil
}

// WaitActive waits until a target is active.
func (s *Switch[T]) WaitActive(ctx context.Context) (string, error) {
	for {
		if s.closed.Load() {
			return "", ErrClosed
		}
		g := s.cur.Load()
		if g.t != nil {
			return g.t.name, nil
		}
		select {
		case <-g.changed:
		case <-ctx.Done():
			return "", ctx.Err()
		case <-s.done:
			return "", ErrClosed
		}
	}
}

// Recheck asks the source to check the active target immediately.
func (s *Switch[T]) Recheck() {
	s.src.Recheck()
}

// Subscribe registers a callback for switch events. Callbacks are called
// sequentially from the coordinator goroutine.
func (s *Switch[T]) Subscribe(fn func(SwitchEvent)) (cancel func()) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.subSeq++
	id := s.subSeq
	s.subs[id] = fn
	return func() {
		s.mu.Lock()
		delete(s.subs, id)
		s.mu.Unlock()
	}
}

// Close stops following the source. After Close, Acquire, Do and
// WaitActive fail with ErrClosed; targets acquired before stay usable until
// released. Close does not close or park the targets.
func (s *Switch[T]) Close() error {
	s.closed.Store(true)
	s.cancel()
	<-s.done
	return nil
}

func (s *Switch[T]) watch() {
	err := s.src.Watch(s.ctx, func(active string, ok bool) {
		s.mu.Lock()
		s.desired.name, s.desired.ok, s.desired.set = active, ok, true
		s.desired.rev++
		s.mu.Unlock()
		select {
		case s.wake <- struct{}{}:
		default:
		}
	})
	if err != nil && s.ctx.Err() == nil {
		// Keep the last known state: a source failure must not stop a
		// working target.
		s.log.Error(LogMsgSwitchSourceStopped, slog.Any(LogKeyError, err))
	}
}

// loop is the coordinator.
func (s *Switch[T]) loop() {
	defer close(s.done)

	var retry <-chan time.Time
	// parkTimer fires at the earliest parking retry. Wake-ups by the source
	// or by releases do not bring a failed parking forward.
	parkTimer := time.NewTimer(time.Hour)
	parkTimer.Stop()
	defer parkTimer.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.wake:
		case <-s.released:
		case <-retry:
			retry = nil
		case <-parkTimer.C:
		}

		s.mu.Lock()
		name, ok, set, rev := s.desired.name, s.desired.ok, s.desired.set, s.desired.rev
		s.mu.Unlock()

		if set {
			if err := s.transition(name, ok, rev); err != nil && retry == nil {
				retry = time.After(switchRetryDelay)
			}
		}
		if next := s.parkIdle(); !next.IsZero() {
			parkTimer.Reset(time.Until(next))
		} else {
			parkTimer.Stop()
		}
	}
}

// transition makes the named target active, or none if ok is false. rev is
// the revision of the desired state it implements.
func (s *Switch[T]) transition(name string, ok bool, rev uint64) error {
	cur := s.cur.Load()
	if (cur.t != nil) == ok && cur.name() == name {
		return nil
	}

	if ok {
		if _, exists := s.targets[name]; !exists {
			err := fmt.Errorf("%w: %q", ErrUnknownTarget, name)
			s.log.Error(LogMsgSwitchUnknownTarget, slog.String(LogKeyTarget, name))
			s.retire(cur, err)
			return nil
		}
	}

	// Stop handing out the previous target before preparing the new one:
	// the source says it is not active anymore.
	if cur.t != nil {
		s.retire(cur, nil)
	}
	if !ok {
		// No active target (for example, a federation is switching). Keep
		// the targets as they are: the previous one may become active
		// again.
		return nil
	}

	t := s.targets[name]
	// An activation attempt may change the target even if it fails (a pool
	// starts connecting before it waits for a master), so the parking is not
	// confirmed anymore.
	t.parked = false
	t.parkRetryAt = time.Time{}
	if err := s.activate(t.target); err != nil {
		s.log.Error(LogMsgSwitchActivateFailed, slog.String(LogKeyTarget, name),
			slog.Any(LogKeyError, err))
		s.emit(SwitchEvent{To: name, Err: err})
		return err
	}

	// If the source has moved on while the target was activated, it is not
	// published; parkIdle parks it once another target is active.
	s.publishIfCurrent(t, rev)
	return nil
}

// retire stops handing out the active generation prev, waits for the
// releases of its target up to DrainTimeout and notifies subscribers.
func (s *Switch[T]) retire(prev *generation[T], err error) {
	s.mu.Lock()
	s.cur.Store(newGeneration[T](nil))
	s.mu.Unlock()
	prev.closed.Store(true)
	close(prev.changed)

	if t := prev.t; t != nil {
		timer := time.NewTimer(s.opts.DrainTimeout)
	drain:
		for t.leases.Load() > 0 {
			select {
			case <-s.released:
			case <-timer.C:
				s.log.Warn(LogMsgSwitchDrainTimeout, slog.String(LogKeyTarget, t.name))
				break drain
			case <-s.ctx.Done():
				break drain
			}
		}
		timer.Stop()
	}
	if prev.t != nil || err != nil {
		s.emit(SwitchEvent{From: prev.name(), Err: err})
	}
}

// publishIfCurrent publishes the target if the desired state has not
// changed since revision rev. The check and the publication happen under
// the lock that source updates take, so an update either is seen here or
// comes after the publication and triggers another transition.
func (s *Switch[T]) publishIfCurrent(t *switchTarget[T], rev uint64) bool {
	s.mu.Lock()
	if s.desired.rev != rev {
		s.mu.Unlock()
		return false
	}
	prev := s.cur.Swap(newGeneration(t))
	s.mu.Unlock()

	prev.closed.Store(true)
	close(prev.changed)
	s.emit(SwitchEvent{From: prev.name(), To: t.name})
	return true
}

func (s *Switch[T]) activate(target T) error {
	ctx, cancel := context.WithTimeout(s.ctx, s.opts.ActivateTimeout)
	defer cancel()

	if sw, ok := any(target).(Switchable); ok {
		return sw.Activate(ctx)
	}
	if s.opts.Ready != nil {
		return s.opts.Ready(ctx, target)
	}
	return nil
}

// parkIdle parks every Switchable target that is not active, not parked and
// not in use, while some target is active. A target in use is parked by a
// later call, after its last release wakes the coordinator. Only the
// coordinator activates and parks targets, so a target cannot become active
// between the checks and Deactivate.
//
// A target whose parking has failed is not retried before its parkRetryAt,
// which is counted from the moment the failed Deactivate returned. parkIdle
// returns the earliest pending retry time, or zero if none.
func (s *Switch[T]) parkIdle() time.Time {
	active := s.cur.Load()
	if active.t == nil {
		// No active target: keep the targets as they are.
		return time.Time{}
	}

	var next time.Time
	later := func(at time.Time) {
		if next.IsZero() || at.Before(next) {
			next = at
		}
	}
	for _, t := range s.targets {
		if t == active.t || t.parked || t.leases.Load() > 0 {
			continue
		}
		// Deactivate of a previous target may take up to DrainTimeout, so
		// the time is taken for every target.
		if time.Now().Before(t.parkRetryAt) {
			later(t.parkRetryAt)
			continue
		}
		if sw, ok := any(t.target).(Switchable); ok {
			ctx, cancel := context.WithTimeout(s.ctx, s.opts.DrainTimeout)
			err := sw.Deactivate(ctx)
			cancel()
			if err != nil {
				s.log.Warn(LogMsgSwitchDeactivateFailed, slog.String(LogKeyTarget, t.name),
					slog.Any(LogKeyError, err))
				t.parkRetryAt = time.Now().Add(switchRetryDelay)
				later(t.parkRetryAt)
				continue
			}
		}
		t.parked = true
		t.parkRetryAt = time.Time{}
	}
	return next
}

func (s *Switch[T]) emit(ev SwitchEvent) {
	s.mu.Lock()
	subs := make([]func(SwitchEvent), 0, len(s.subs))
	for _, fn := range s.subs {
		subs = append(subs, fn)
	}
	s.mu.Unlock()

	for _, fn := range subs {
		fn(ev)
	}
}

// ManualSource is an ActiveSource controlled by the application or an
// operator.
type ManualSource struct {
	mu      sync.Mutex
	active  string
	changed chan struct{}
}

var _ ActiveSource = (*ManualSource)(nil)

// NewManualSource creates a source with the active target; an empty name
// means no active target.
func NewManualSource(active string) *ManualSource {
	return &ManualSource{active: active, changed: make(chan struct{})}
}

// Set makes the named target active; an empty name means no active target.
func (m *ManualSource) Set(active string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.active == active {
		return
	}
	m.active = active
	close(m.changed)
	m.changed = make(chan struct{})
}

// Watch reports the active target until ctx is done.
func (m *ManualSource) Watch(ctx context.Context, update func(string, bool)) error {
	for {
		m.mu.Lock()
		active, changed := m.active, m.changed
		m.mu.Unlock()

		update(active, active != "")

		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Recheck does nothing: the state changes only by Set.
func (m *ManualSource) Recheck() {}

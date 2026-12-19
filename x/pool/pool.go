package pool

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tarantool/go-tarantool/v3"
)

type poolState uint8

const (
	stateActive poolState = iota
	stateParked
	stateClosed
)

// Pool is a connection pool for a set of Tarantool instances with metadata
// of type M. Metadata must not be modified after it is passed to the pool,
// see Instance.Meta.
//
// Experimental: see the package documentation.
type Pool[M any] struct {
	opts Opts[M]
	log  *slog.Logger
	// connLogger is the user logger without the pool group. It is passed to
	// connections that have no logger of their own.
	connLogger *slog.Logger

	// mu guards everything below and the mutable fields of endpoints. It
	// is never held during network calls.
	mu    sync.Mutex
	state poolState
	// stateCh is closed and replaced on every change of state.
	stateCh chan struct{}
	ends    map[string]*endpoint[M]
	// lay is the composition of the pool shared by views. It is rebuilt
	// only when an instance is added or removed.
	lay *layout[M]
	// running holds every endpoint whose goroutine has not exited yet,
	// including removed ones that are still closing their connections, so
	// Close and Shutdown can force them.
	running map[*endpoint[M]]struct{}

	subs   map[uint64]*subscriber[M]
	subSeq uint64

	watchers map[*poolWatcher]struct{}

	// view is the published immutable snapshot used without locks.
	view atomic.Pointer[view[M]]

	wg sync.WaitGroup
}

// layout is the composition of the pool: the endpoints sorted by name. It
// changes only on Add and Remove, so views share it instead of rebuilding
// it on every state change.
type layout[M any] struct {
	ends  []*endpoint[M]
	index map[string]int
}

// view is an immutable snapshot of the pool.
type view[M any] struct {
	state poolState
	lay   *layout[M]
	// states and conns are indexed like lay.ends. A connection is nil
	// unless the instance is ready.
	states []InstanceState[M]
	conns  []*tarantool.Connection
	// ready are the connections of the instances the picker was built from,
	// in the order of Snapshot.Instances, and readyEnds are their endpoints.
	// Fenced instances are not among them.
	ready     []*tarantool.Connection
	readyEnds []*endpoint[M]
	picker    Picker
	first     FirstPicker // nil if the picker has no fast path
	// levels is the picker of the built-in balancers. It selects instances
	// by their indexes in ready, without lookups by name and allocations.
	levels  *levelPicker
	masters int
	// changed is closed when a newer view is published.
	changed chan struct{}
}

func (v *view[M]) err() error {
	switch v.state {
	case stateClosed:
		return ErrClosed
	case stateParked:
		return ErrDeactivated
	default:
		return nil
	}
}

// all returns the instance states with live values filled in.
func (v *view[M]) all() iter.Seq[InstanceState[M]] {
	return func(yield func(InstanceState[M]) bool) {
		for i := range v.states {
			if !yield(v.live(i)) {
				return
			}
		}
	}
}

// live returns the state of the instance with the index i and fills in the
// values that change too often to publish a view: they are read from the
// connection and the endpoint on demand.
func (v *view[M]) live(i int) InstanceState[M] {
	st := v.states[i]
	if conn := v.conns[i]; conn != nil {
		st.InFlight = conn.InFlight()
	}
	e := v.lay.ends[i]
	if lat := time.Duration(e.checkLatency.Load()); lat > 0 {
		st.CheckLatency = lat
	}
	st.Attempts = e.attempts.Load()
	st.Failures = e.failures.Load()
	st.Err = e.lastErr()
	return st
}

// owns reports whether the connection is a ready connection of the pool.
func (p *Pool[M]) owns(conn *tarantool.Connection) bool {
	return conn != nil && slices.Contains(p.view.Load().conns, conn)
}

// endpoint is a pool member served by its own goroutine.
type endpoint[M any] struct {
	inst Instance[M]

	ctx    context.Context
	cancel context.CancelFunc
	// refresh requests an immediate role check.
	refresh chan struct{}
	// rewatch requests a sync of pool watchers after a pushed role change.
	rewatch chan struct{}
	done    chan struct{}

	// The fields below are guarded by Pool.mu.
	st InstanceState[M]
	// checkLatency is the last role check duration. It changes on every
	// check and is read on demand, so a check does not publish a view.
	checkLatency atomic.Int64
	// attempts, failures and err change on every connection attempt while
	// the instance is down. They are read on demand as well, so a failed
	// attempt does not publish a view; st holds their values as of the
	// last published change.
	attempts atomic.Uint64
	failures atomic.Uint32
	err      atomic.Pointer[error]

	conn *tarantool.Connection // set only while the instance is ready
	// addr is the address of the last ready connection, for logs.
	addr     string
	liveConn *tarantool.Connection // any open connection, for a forced close
	removed  bool
	graceful bool
	// pushSeq counts role pushes, so a periodic check that started before a
	// push does not overwrite the newer pushed role.
	pushSeq uint64
	// fences counts the fencings in a row. A request that succeeds reads it
	// without the lock to reset it, so it is atomic.
	fences atomic.Uint32
	// fenceSeq identifies the current fence: it changes when a fence is set
	// or cleared, so an expired timer of an old fence does nothing.
	fenceSeq   uint64
	fenceTimer *time.Timer
}

// New creates a pool and starts connecting to the instances in background.
// It does not wait for connections: use WaitReady or WaitFor for that.
func New[M any](opts Opts[M], instances ...Instance[M]) (*Pool[M], error) {
	seen := make(map[string]struct{}, len(instances))
	for _, inst := range instances {
		if err := validateInstance(inst); err != nil {
			return nil, err
		}
		if _, ok := seen[inst.Name]; ok {
			return nil, fmt.Errorf("%w: %q", ErrInstanceExists, inst.Name)
		}
		seen[inst.Name] = struct{}{}
	}

	connLogger := opts.Logger
	opts = opts.withDefaults()
	p := &Pool[M]{
		opts:       opts,
		log:        opts.Logger,
		connLogger: connLogger,
		state:      stateActive,
		stateCh:    make(chan struct{}),
		ends:       make(map[string]*endpoint[M], len(instances)),
		running:    make(map[*endpoint[M]]struct{}, len(instances)),
		subs:       make(map[uint64]*subscriber[M]),
		watchers:   make(map[*poolWatcher]struct{}),
	}

	p.mu.Lock()
	// A single view for all instances: publishing one per instance would
	// take quadratic time.
	added := make([]*endpoint[M], 0, len(instances))
	for _, inst := range instances {
		added = append(added, p.addLocked(inst))
	}
	p.relayoutLocked()
	p.publishLocked()
	for _, e := range added {
		p.emitLocked(Event[M]{Name: e.inst.Name, Kind: EventAdded, New: e.st})
	}
	p.mu.Unlock()

	return p, nil
}

func validateInstance[M any](inst Instance[M]) error {
	var errs []error
	if inst.Name == "" {
		errs = append(errs, errors.New("empty name"))
	}
	if inst.Dialer == nil {
		errs = append(errs, errors.New("nil dialer"))
	}
	if inst.Opts.Reconnect != 0 {
		errs = append(errs, errors.New("Opts.Reconnect must be zero"))
	}
	if inst.Opts.MaxReconnects != 0 {
		errs = append(errs, errors.New("Opts.MaxReconnects must be zero"))
	}
	if inst.Opts.Notify != nil {
		errs = append(errs, errors.New("Opts.Notify must be nil"))
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("%w %q: %w", ErrInvalidInstance, inst.Name, err)
	}
	return nil
}

//
// Composition.
//

// Add adds an instance and starts connecting to it in background.
func (p *Pool[M]) Add(inst Instance[M]) error {
	if err := validateInstance(inst); err != nil {
		return err
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state == stateClosed {
		return ErrClosed
	}
	if _, ok := p.ends[inst.Name]; ok {
		return fmt.Errorf("%w: %q", ErrInstanceExists, inst.Name)
	}
	e := p.addLocked(inst)
	p.relayoutLocked()
	p.publishLocked()
	p.emitLocked(Event[M]{Name: inst.Name, Kind: EventAdded, New: e.st})
	p.log.Info(LogMsgInstanceAdded, slog.String(LogKeyInstance, inst.Name))
	return nil
}

// addLocked registers an endpoint and starts its goroutine. The caller
// rebuilds the layout and publishes a view: the goroutine waits for p.mu
// until then.
func (p *Pool[M]) addLocked(inst Instance[M]) *endpoint[M] {
	ctx, cancel := context.WithCancel(context.Background())
	e := &endpoint[M]{
		inst:    inst,
		ctx:     ctx,
		cancel:  cancel,
		refresh: make(chan struct{}, 1),
		rewatch: make(chan struct{}, 1),
		done:    make(chan struct{}),
		st: InstanceState[M]{
			Name:   inst.Name,
			Meta:   inst.Meta,
			Health: HealthConnecting,
			Since:  time.Now(),
		},
	}
	p.ends[inst.Name] = e
	p.running[e] = struct{}{}

	p.wg.Add(1)
	go p.run(e)
	return e
}

// Remove removes an instance. Its connection is closed gracefully; Remove
// waits for that until ctx expires.
func (p *Pool[M]) Remove(ctx context.Context, name string) error {
	p.mu.Lock()
	e, ok := p.ends[name]
	if !ok {
		p.mu.Unlock()
		return fmt.Errorf("%w: %q", ErrUnknownInstance, name)
	}
	delete(p.ends, name)
	e.removed = true
	e.graceful = true
	e.cancel()
	p.relayoutLocked()
	p.publishLocked()
	p.emitLocked(Event[M]{Name: name, Kind: EventRemoved, Old: e.st, New: e.st})
	p.mu.Unlock()
	p.log.Info(LogMsgInstanceRemoved, slog.String(LogKeyInstance, name))

	select {
	case <-e.done:
		return nil
	case <-ctx.Done():
		p.forceClose(e)
		return ctx.Err()
	}
}

// UpdateMeta replaces the instance metadata without reconnecting.
func (p *Pool[M]) UpdateMeta(name string, meta M) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	e, ok := p.ends[name]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownInstance, name)
	}
	old := e.st
	e.inst.Meta = meta
	e.st.Meta = meta
	p.publishLocked()
	p.emitLocked(Event[M]{Name: name, Kind: EventMetaChanged, Old: old, New: e.st})
	return nil
}

// Replace replaces the instance configuration and reconnects.
//
// The prototype implements it as Remove followed by Add, so subscribers get
// EventRemoved and EventAdded.
func (p *Pool[M]) Replace(ctx context.Context, inst Instance[M]) error {
	if err := validateInstance(inst); err != nil {
		return err
	}
	if err := p.Remove(ctx, inst.Name); err != nil {
		return err
	}
	return p.Add(inst)
}

// Reconcile makes the pool composition equal to instances. New instances are
// added and missing ones are removed. For an existing instance Replace is
// called if needReplace(prev, next) reports true, otherwise UpdateMeta. A nil
// needReplace never replaces.
func (p *Pool[M]) Reconcile(ctx context.Context, instances []Instance[M],
	needReplace func(prev, next Instance[M]) bool) error {
	wanted := make(map[string]Instance[M], len(instances))
	for _, inst := range instances {
		wanted[inst.Name] = inst
	}

	p.mu.Lock()
	current := make(map[string]Instance[M], len(p.ends))
	for name, e := range p.ends {
		current[name] = e.inst
	}
	p.mu.Unlock()

	var errs []error
	for name := range current {
		if _, ok := wanted[name]; !ok {
			errs = append(errs, p.Remove(ctx, name))
		}
	}
	for name, inst := range wanted {
		old, ok := current[name]
		switch {
		case !ok:
			errs = append(errs, p.Add(inst))
		case needReplace != nil && needReplace(old, inst):
			errs = append(errs, p.Replace(ctx, inst))
		default:
			errs = append(errs, p.UpdateMeta(name, inst.Meta))
		}
	}
	return errors.Join(errs...)
}

//
// Requests.
//

// Do sends the request to an instance selected for the mode.
func (p *Pool[M]) Do(req tarantool.Request, mode Mode) tarantool.Future {
	return p.DoRoute(req, Route{Mode: mode})
}

// DoRoute sends the request to the first ready instance of the balancer
// plan for the route.
func (p *Pool[M]) DoRoute(req tarantool.Request, r Route) tarantool.Future {
	v := p.view.Load()

	// A request bound to a connection (a prepared statement, a stream) goes
	// to its connection: the route was checked when the statement or the
	// stream was created. Only the pool state applies to it.
	if cr, ok := req.(tarantool.ConnectedRequest); ok {
		if err := v.err(); err != nil {
			return tarantool.NewFutureWithErr(req, err)
		}
		for i, conn := range v.conns {
			if conn != nil && conn == cr.Conn() {
				return p.do(v.lay.ends[i], conn, req)
			}
		}
		return tarantool.NewFutureWithErr(req, ErrUnknownInstance)
	}

	if err := p.routeErr(v, r); err != nil {
		return tarantool.NewFutureWithErr(req, err)
	}
	conn, e, err := v.pick(r, req)
	if err != nil {
		return tarantool.NewFutureWithErr(req, err)
	}
	return p.do(e, conn, req)
}

// routeErr reports whether the view may serve the route at all. Every way
// to send a request or to check readiness for a route goes through it.
func (p *Pool[M]) routeErr(v *view[M], r Route) error {
	if err := v.err(); err != nil {
		return err
	}
	if p.opts.MultipleMasters == MultiMasterReject && v.masters > 1 &&
		(r.Mode == ModeRW || r.Mode == ModePreferRW) {
		return ErrMultipleMasters
	}
	return nil
}

// pick selects a connection for the route and returns it with its endpoint.
func (v *view[M]) pick(r Route, req tarantool.Request) (*tarantool.Connection, *endpoint[M],
	error) {
	if v.levels != nil {
		if i, ok := v.levels.firstIndex(r.Mode); ok {
			if conn := v.ready[i]; !conn.ClosedNow() {
				return conn, v.readyEnds[i], nil
			}
		}
		return v.pickLevels(r.Mode)
	}

	info := PickInfo{Route: r, Request: req}
	if v.first != nil {
		if c, ok := v.first.First(info); ok {
			if conn, e := v.routable(c.Name); conn != nil && !conn.ClosedNow() {
				return conn, e, nil
			}
		}
	}
	return v.pickPlan(info)
}

// pickLevels walks the plan of the built-in picker without allocations.
func (v *view[M]) pickLevels(mode Mode) (*tarantool.Connection, *endpoint[M], error) {
	found := -1
	v.levels.walk(mode, func(i int) bool {
		if !v.ready[i].ClosedNow() {
			found = i
			return false
		}
		return true
	})
	if found < 0 {
		return nil, nil, fmt.Errorf("%w: mode %s", ErrNoInstance, mode)
	}
	return v.ready[found], v.readyEnds[found], nil
}

// pickPlan walks the whole plan of a custom picker. It is a separate
// function: a range over an iterator moves the results of the enclosing
// function to the heap, and the fast path in pick must not allocate.
func (v *view[M]) pickPlan(info PickInfo) (*tarantool.Connection, *endpoint[M], error) {
	for c := range v.picker.Plan(info) {
		if conn, e := v.routable(c.Name); conn != nil && !conn.ClosedNow() {
			return conn, e, nil
		}
	}
	return nil, nil, fmt.Errorf("%w: mode %s", ErrNoInstance, info.Route.Mode)
}

// routable returns the connection of the named instance and its endpoint if
// the instance may get routed requests: it is ready and not fenced. A custom
// picker is built without fenced instances, but a balancer may keep its own
// list of names.
func (v *view[M]) routable(name string) (*tarantool.Connection, *endpoint[M]) {
	i, ok := v.lay.index[name]
	if !ok || v.states[i].Fenced {
		return nil, nil
	}
	return v.conns[i], v.lay.ends[i]
}

// DoOn sends the request to the named instance.
func (p *Pool[M]) DoOn(req tarantool.Request, name string) tarantool.Future {
	v := p.view.Load()
	if err := v.err(); err != nil {
		return tarantool.NewFutureWithErr(req, err)
	}
	i, ok := v.lay.index[name]
	if !ok {
		return tarantool.NewFutureWithErr(req, fmt.Errorf("%w: %q", ErrUnknownInstance, name))
	}
	conn := v.conns[i]
	if conn == nil {
		return tarantool.NewFutureWithErr(req, fmt.Errorf("%w: %q", ErrInstanceNotReady, name))
	}
	return p.do(v.lay.ends[i], conn, req)
}

// Doer returns a tarantool.Doer that sends requests by the route.
func (p *Pool[M]) Doer(r Route) tarantool.Doer {
	return routeDoer[M]{pool: p, route: r}
}

type routeDoer[M any] struct {
	pool  *Pool[M]
	route Route
}

func (d routeDoer[M]) Do(req tarantool.Request) tarantool.Future {
	return d.pool.DoRoute(req, d.route)
}

// Attempt is a candidate of a plan together with the connection from the
// same snapshot of the pool.
type Attempt struct {
	// Name is the instance name.
	Name string
	// Doer sends requests to the instance connection of the snapshot.
	Doer tarantool.Doer
	// Done is the balancer callback for the result of the attempt, if any.
	Done func(DoneInfo)
}

// Plan returns the balancer plan for the route bound to one snapshot of the
// pool: only instances with a live connection in that snapshot are yielded.
// A caller that owns retries, such as a vshard router, sends a request to
// the first attempt and goes on along the plan on a retriable error.
func (p *Pool[M]) Plan(r Route) (iter.Seq[Attempt], error) {
	v := p.view.Load()
	if err := p.routeErr(v, r); err != nil {
		return nil, err
	}
	if v.levels != nil {
		return func(yield func(Attempt) bool) {
			v.levels.walk(r.Mode, func(i int) bool {
				conn := v.ready[i]
				if conn.ClosedNow() {
					return true
				}
				return yield(Attempt{Name: v.levels.names[i],
					Doer: p.doer(v.readyEnds[i], conn)})
			})
		}, nil
	}
	return func(yield func(Attempt) bool) {
		for c := range v.picker.Plan(PickInfo{Route: r}) {
			conn, e := v.routable(c.Name)
			if conn == nil || conn.ClosedNow() {
				continue
			}
			if !yield(Attempt{Name: c.Name, Doer: p.doer(e, conn), Done: c.Done}) {
				return
			}
		}
	}, nil
}

// NewStream creates a stream on an instance selected for the route.
func (p *Pool[M]) NewStream(r Route) (*tarantool.Stream, error) {
	v := p.view.Load()
	if err := p.routeErr(v, r); err != nil {
		return nil, err
	}
	conn, _, err := v.pick(r, nil)
	if err != nil {
		return nil, err
	}
	return conn.NewStream()
}

// NewPrepared prepares the statement on an instance selected for the route.
func (p *Pool[M]) NewPrepared(expr string, r Route) (*tarantool.Prepared, error) {
	v := p.view.Load()
	if err := p.routeErr(v, r); err != nil {
		return nil, err
	}
	conn, _, err := v.pick(r, nil)
	if err != nil {
		return nil, err
	}
	return conn.NewPrepared(expr)
}

// Report forwards an application-level outcome to the balancer if it
// implements Reporter.
func (p *Pool[M]) Report(name string, o Outcome) {
	if r, ok := p.opts.Balancer.(Reporter); ok {
		r.Report(name, o)
	}
}

// Refresh requests an immediate role check of the instance, for example
// after a NON_MASTER error. It does not wait for the check.
func (p *Pool[M]) Refresh(name string) error {
	p.mu.Lock()
	e, ok := p.ends[name]
	p.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownInstance, name)
	}
	select {
	case e.refresh <- struct{}{}:
	default:
	}
	return nil
}

//
// State.
//

// Instances returns a consistent snapshot of all instances sorted by name.
func (p *Pool[M]) Instances() iter.Seq[InstanceState[M]] {
	return p.view.Load().all()
}

// Instance returns the state of the named instance.
func (p *Pool[M]) Instance(name string) (InstanceState[M], bool) {
	v := p.view.Load()
	i, ok := v.lay.index[name]
	if !ok {
		return InstanceState[M]{}, false
	}
	return v.live(i), true
}

// Summary returns an aggregated state of the pool.
func (p *Pool[M]) Summary() Summary {
	var s Summary
	for st := range p.Instances() {
		s.Total++
		s.InFlight += st.InFlight
		switch st.Health {
		case HealthReady:
			s.Ready++
			if st.Fenced {
				s.Fenced++
			}
			if st.Role == RoleMaster {
				s.Masters = append(s.Masters, st.Name)
			}
		case HealthConnecting:
			s.Connecting++
		case HealthDown:
			s.Down++
		case HealthParked:
			s.Parked++
		}
	}
	return s
}

// IsReady reports whether a ready instance can serve the mode now. The
// result may be stale right after the call; use it for readiness probes.
func (p *Pool[M]) IsReady(mode Mode) bool {
	return p.readyFor(p.view.Load(), mode, false)
}

// readyFor reports whether the view may serve the mode and has a ready
// instance for it. A fenced instance counts only if withFenced is true.
func (p *Pool[M]) readyFor(v *view[M], mode Mode, withFenced bool) bool {
	return p.routeErr(v, Route{Mode: mode}) == nil &&
		readyFor[M](mode, withFenced)(slices.Values(v.states))
}

// WaitFor waits until cond is true for the pool state. The condition is
// rechecked on every published change of an instance state.
//
// The states passed to cond have no live values: InFlight is zero, and
// CheckLatency, Attempts, Failures and Err are the ones of the last state
// change, because changes of these values are not published and would not
// wake WaitFor.
func (p *Pool[M]) WaitFor(ctx context.Context,
	cond func(iter.Seq[InstanceState[M]]) bool) error {
	return p.waitFor(ctx, func(v *view[M]) bool {
		return cond(slices.Values(v.states))
	})
}

func (p *Pool[M]) waitFor(ctx context.Context, cond func(*view[M]) bool) error {
	for {
		v := p.view.Load()
		if v.state == stateClosed {
			return ErrClosed
		}
		if cond(v) {
			return nil
		}
		select {
		case <-v.changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// WaitReady waits until a ready instance can serve the mode and the route
// policies allow it.
func (p *Pool[M]) WaitReady(ctx context.Context, mode Mode) error {
	return p.waitFor(ctx, func(v *view[M]) bool { return p.readyFor(v, mode, false) })
}

// WaitInstance waits until the named instance is ready.
func (p *Pool[M]) WaitInstance(ctx context.Context, name string) error {
	return p.WaitFor(ctx, func(states iter.Seq[InstanceState[M]]) bool {
		for st := range states {
			if st.Name == name {
				return st.Health == HealthReady
			}
		}
		return false
	})
}

//
// Lifecycle.
//

// Deactivate parks the pool: new requests fail with ErrDeactivated,
// connections are closed gracefully and the pool does not reconnect until
// Activate. It waits until every instance is parked or ctx expires.
func (p *Pool[M]) Deactivate(ctx context.Context) error {
	p.mu.Lock()
	switch p.state {
	case stateClosed:
		p.mu.Unlock()
		return ErrClosed
	case stateActive:
		for _, e := range p.ends {
			e.graceful = true
		}
		p.setStateLocked(stateParked)
		p.log.Info(LogMsgPoolDeactivated)
	case stateParked:
	}
	p.mu.Unlock()

	return p.waitView(ctx, func(v *view[M]) bool {
		for _, st := range v.states {
			if st.Health != HealthParked {
				return false
			}
		}
		return true
	})
}

// Activate resumes a parked pool and waits until a master is ready or ctx
// expires. A fenced master counts: the pool is connected, and whether its
// cluster serves requests is up to the cluster.
func (p *Pool[M]) Activate(ctx context.Context) error {
	p.mu.Lock()
	switch p.state {
	case stateClosed:
		p.mu.Unlock()
		return ErrClosed
	case stateParked:
		for _, e := range p.ends {
			e.graceful = false
		}
		p.setStateLocked(stateActive)
		p.log.Info(LogMsgPoolActivated)
	case stateActive:
	}
	p.mu.Unlock()

	return p.waitFor(ctx, func(v *view[M]) bool { return p.readyFor(v, ModeRW, true) })
}

// Close closes all connections immediately and stops the pool.
func (p *Pool[M]) Close() error {
	p.stop(false)
	// Endpoints that are closing connections gracefully (after Deactivate
	// or Remove) do not watch their context: force them.
	p.forceCloseRunning()
	p.wg.Wait()
	p.flushSubscribers()
	return nil
}

// Shutdown closes all connections gracefully: it waits for in-flight
// requests until ctx expires and then closes the rest immediately.
func (p *Pool[M]) Shutdown(ctx context.Context) error {
	p.stop(true)

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	var err error
	select {
	case <-done:
	case <-ctx.Done():
		err = ctx.Err()
		p.forceCloseRunning()
		<-done
	}
	p.flushSubscribers()
	return err
}

func (p *Pool[M]) stop(graceful bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state == stateClosed {
		return
	}
	for e := range p.running {
		e.graceful = graceful
		e.cancel()
	}
	p.setStateLocked(stateClosed)
	p.log.Info(LogMsgPoolClosed, slog.Bool(LogKeyGraceful, graceful))
}

// forceCloseRunning closes every open connection of every endpoint that has
// not exited yet, including removed ones.
func (p *Pool[M]) forceCloseRunning() {
	p.mu.Lock()
	conns := make([]*tarantool.Connection, 0, len(p.running))
	for e := range p.running {
		e.graceful = false
		if e.liveConn != nil {
			conns = append(conns, e.liveConn)
		}
	}
	p.mu.Unlock()

	for _, conn := range conns {
		_ = conn.Close()
	}
}

func (p *Pool[M]) forceClose(e *endpoint[M]) {
	p.mu.Lock()
	conn := e.liveConn
	p.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

func (p *Pool[M]) setStateLocked(s poolState) {
	p.state = s
	close(p.stateCh)
	p.stateCh = make(chan struct{})
	p.publishLocked()
}

// waitView waits until cond is true for a published view. Unlike WaitFor it
// works on a closed pool as well.
func (p *Pool[M]) waitView(ctx context.Context, cond func(*view[M]) bool) error {
	for {
		v := p.view.Load()
		if cond(v) {
			return nil
		}
		if v.state == stateClosed {
			return ErrClosed
		}
		select {
		case <-v.changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

//
// Snapshots.
//

// relayoutLocked rebuilds the layout after an instance is added or removed.
func (p *Pool[M]) relayoutLocked() {
	names := slices.Sorted(maps.Keys(p.ends))
	lay := &layout[M]{
		ends:  make([]*endpoint[M], len(names)),
		index: make(map[string]int, len(names)),
	}
	for i, name := range names {
		lay.ends[i] = p.ends[name]
		lay.index[name] = i
	}
	p.lay = lay
}

// publishLocked builds and publishes a new view. It must be called with
// p.mu held after every change visible to readers.
func (p *Pool[M]) publishLocked() {
	n := len(p.lay.ends)
	v := &view[M]{
		state:   p.state,
		lay:     p.lay,
		states:  make([]InstanceState[M], n),
		conns:   make([]*tarantool.Connection, n),
		changed: make(chan struct{}),
	}

	var ready []InstanceState[M]
	for i, e := range p.lay.ends {
		v.states[i] = e.st
		if e.st.Health == HealthReady && e.conn != nil && p.state == stateActive {
			v.conns[i] = e.conn
			// A fenced master is still a master of the cluster: it counts
			// for the multiple masters policy.
			if e.st.Role == RoleMaster {
				v.masters++
			}
			if e.st.Fenced {
				continue
			}
			ready = append(ready, e.st)
			v.ready = append(v.ready, e.conn)
			v.readyEnds = append(v.readyEnds, e)
		}
	}
	v.picker = p.opts.Balancer.Build(Snapshot[M]{Instances: ready})
	v.first, _ = v.picker.(FirstPicker)
	v.levels, _ = v.picker.(*levelPicker)
	p.logMastersLocked(p.view.Load(), v)

	if old := p.view.Swap(v); old != nil {
		close(old.changed)
	}
}

// logMastersLocked logs when an active pool gets more than one ready master
// and when it has at most one again.
func (p *Pool[M]) logMastersLocked(prev, next *view[M]) {
	multiple := func(v *view[M]) bool {
		return v != nil && v.state == stateActive && v.masters > 1
	}
	switch {
	case multiple(next) && !multiple(prev):
		p.log.Warn(LogMsgMultipleMasters, slog.Any(LogKeyMasters, next.masterNames()),
			slog.String(LogKeyPolicy, p.opts.MultipleMasters.String()))
	case !multiple(next) && multiple(prev) && next.state == stateActive:
		p.log.Info(LogMsgMultipleMastersResolved, slog.Any(LogKeyMasters, next.masterNames()))
	}
}

// masterNames returns the names of the ready masters.
func (v *view[M]) masterNames() []string {
	var names []string
	for i, st := range v.states {
		if v.conns[i] != nil && st.Role == RoleMaster {
			names = append(names, st.Name)
		}
	}
	return names
}

func (p *Pool[M]) flushSubscribers() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.flushSubscribersLocked()
}

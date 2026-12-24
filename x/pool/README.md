# Experimental connection pool

> **Experimental.** The package `github.com/tarantool/go-tarantool/v3/x/pool`
> is a prototype of the connection pool planned for go-tarantool v4. Its API
> may change or be removed in any release without notice. Do not use it in
> production code yet. The stable pool is
> [`github.com/tarantool/go-tarantool/v3/pool`](../../pool).

The package keeps connections to a set of Tarantool instances, tracks their
roles and health, and routes requests to them through a pluggable balancer.

## Table of contents

* [Why a new pool](#why-a-new-pool)
* [Quick start](#quick-start)
* [Balancers](#balancers)
  * [Round-robin and priorities](#round-robin-and-priorities)
  * [Custom balancers](#custom-balancers)
  * [Plans for callers with retries](#plans-for-callers-with-retries)
* [State, events and waiting](#state-events-and-waiting)
  * [Health](#health)
  * [Instance state and summary](#instance-state-and-summary)
  * [Events](#events)
  * [Waiting for conditions](#waiting-for-conditions)
* [Composition](#composition)
* [Roles](#roles)
  * [Role detection](#role-detection)
  * [Monitors](#monitors)
  * [Multiple masters](#multiple-masters)
* [Fencing](#fencing)
* [Watchers](#watchers)
* [Lifecycle](#lifecycle)
  * [Connecting](#connecting)
  * [Deactivate and Activate](#deactivate-and-activate)
  * [Close and Shutdown](#close-and-shutdown)
* [Switching between clusters](#switching-between-clusters)
  * [GeoPool](#geopool)
  * [Failover by the errors of passive clusters](#failover-by-the-errors-of-passive-clusters)
* [Testing with pooltest](#testing-with-pooltest)
* [Migration from the pool package](#migration-from-the-pool-package)
  * [API mapping](#api-mapping)
  * [Errors](#errors)
  * [Behavioural differences](#behavioural-differences)
* [Known limitations](#known-limitations)

## Why a new pool

The v3 `pool` package has several problems that are hard to fix without
breaking its API:

* **Network calls under a pool-wide lock.** The role of an instance
  (`box.status` or `box.info`) is checked while the pool lock is held. Checks
  of all instances run one by one, and a single hung instance blocks role
  updates and routing changes of the whole pool.
* **Roles only by polling.** A role change is noticed only on the next check,
  once per `CheckTimeout`. There is no subscription to `box.status` and no way
  to ask the pool to recheck an instance.
* **Hardcoded round-robin.** There are no priorities (for example, "the local
  data center first"), no custom strategies and no per-instance metadata for
  them.
* **Little visibility and control.** There are no instance metadata, no
  change events, no way to wait for a condition such as "every instance has
  been tried", no way to park a pool, and no way to switch traffic between
  clusters.

The key ideas of `x/pool`:

* **Typed metadata.** `Pool[M]` keeps a user value of type `M` per instance
  (a data center, a weight, a replica set UUID). The pool does not interpret
  it; balancers and subscribers do.
* **Immutable snapshot, lock-free routing.** Every state change publishes an
  immutable snapshot of the pool. Requests are routed by the current snapshot
  without locks, and the pool never makes network calls under its locks.
* **Balancer, Picker, Plan.** A `Balancer` builds a `Picker` for every
  snapshot of ready instances. The picker returns a `Plan`, an ordered
  sequence of candidates for a request. An optional `FirstPicker` fast path
  selects the first candidate without allocations.
* **Pushed roles.** Roles are taken from `box.status` push notifications, and
  periodic checks run as a fallback and a safety net.
* **Health states.** An instance is `connecting`, `ready`, `down` or `parked`,
  so "not tried yet" differs from "tried and failed".
* **Events and waiting.** `Subscribe` delivers changes of instance states;
  `WaitFor` waits for an arbitrary condition over the pool state.
* **Watchers that follow roles.** `NewWatcher` moves a subscription to the new
  master after a failover.
* **Parking.** `Deactivate` and `Activate` park and resume a pool, for example
  the pool of a passive cluster.
* **Switch.** `Switch` routes calls to the active one of several
  geo-replicated clusters, as reported by an external source.
* **Multiple masters policy.** `Opts.MultipleMasters` can reject write
  requests while the pool sees more than one master.

## Quick start

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool"
)

// Meta is user metadata of an instance.
type Meta struct {
	DC string
}

func dialer(addr string) tarantool.NetDialer {
	return tarantool.NetDialer{Address: addr, User: "app", Password: "secret"}
}

func main() {
	// New validates the configuration and starts connecting in background.
	// It does not wait for the network.
	p, err := pool.New(pool.Opts[Meta]{},
		pool.Instance[Meta]{Name: "a", Dialer: dialer("10.0.1.1:3301"),
			Meta: Meta{DC: "dc1"}},
		pool.Instance[Meta]{Name: "b", Dialer: dialer("10.0.2.1:3301"),
			Meta: Meta{DC: "dc2"}},
	)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		// Wait for in-flight requests for up to 5 seconds.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = p.Shutdown(ctx)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Wait until every instance has either connected or failed at least
	// once, and report what is unavailable.
	if err := p.WaitFor(ctx, pool.AllSettled[Meta]); err != nil {
		log.Fatal(err)
	}
	for st := range p.Instances() {
		if st.Health != pool.HealthReady {
			log.Printf("%s in %s is %s: %v", st.Name, st.Meta.DC, st.Health, st.Err)
		}
	}

	// Or wait for exactly what the application needs, for example a master.
	if err := p.WaitReady(ctx, pool.ModeRW); err != nil {
		log.Fatal(err)
	}

	// Send a request to a master.
	data, err := p.Do(tarantool.NewCallRequest("box.info"), pool.ModeRW).Get()
	fmt.Println(data, err)

	// A Route is a mode plus an optional hint for a custom balancer.
	_, err = p.DoRoute(tarantool.NewPingRequest(),
		pool.Route{Mode: pool.ModePreferRO}).Get()
	if errors.Is(err, pool.ErrNoInstance) {
		log.Print("no ready instance")
	}

	// Send a request to the named instance.
	_, err = p.DoOn(tarantool.NewPingRequest(), "b").Get()
	if errors.Is(err, pool.ErrInstanceNotReady) {
		log.Print("b is not ready")
	}

	sum := p.Summary()
	fmt.Printf("ready %d of %d, masters %v\n", sum.Ready, sum.Total, sum.Masters)
}
```

`Close` closes all connections at once; `Shutdown(ctx)` closes them
gracefully, see [Close and Shutdown](#close-and-shutdown).

`Doer(route)` binds a route to the pool and returns a `tarantool.Doer`, so
any API that takes a `Doer`, such as the `box` package, works over the pool.

## Balancers

A balancer is set in `Opts.Balancer`. The default is `RoundRobin`.

The pool keeps the modes of the v3 pool:

| Mode | Instances |
|---|---|
| `ModeAny` | any ready instance |
| `ModeRW` | masters only |
| `ModeRO` | replicas only |
| `ModePreferRW` | masters, then replicas |
| `ModePreferRO` | replicas, then masters |

### Round-robin and priorities

`RoundRobin[M]()` sends requests to the matching instances in turn.

`Priority(prio)` sends requests in turn to the matching instances with the
highest priority and falls back to lower priorities only when no instance of
a higher priority is ready. `RoundRobin` is `Priority` with equal priorities.
The rotation counters are kept by the balancer, so the rotation continues
across snapshots.

```go
// The local data center first; the other one only if no local instance
// is ready.
local := pool.Priority(func(st pool.InstanceState[Meta]) int {
	if st.Meta.DC == "dc1" {
		return 1
	}
	return 0
})

p, err := pool.New(pool.Opts[Meta]{Balancer: local}, instances...)
```

The built-in balancers ignore `Route.Hint` and implement the `FirstPicker`
fast path, so routing a request does not allocate.

### Custom balancers

A balancer implements one method:

```go
type Balancer[M any] interface {
	Build(s Snapshot[M]) Picker
}
```

`Build` is called under the pool lock on every published change of the pool
state and must not block. `Snapshot.Instances` holds only the ready
instances, sorted by name; it is empty while the pool is parked. A balancer
may keep state between snapshots, for example counters.

A `Picker` must be immutable and safe for concurrent use: compute everything
in `Build`. Its `Plan(info)` returns candidates for one call in the preferred
order. `PickInfo` holds the `Route` and the request (the request is nil for
`NewStream`, `NewPrepared` and `Pool.Plan`). The pool sends a request to the
first candidate with a live connection in the same snapshot and skips names
it does not know.

`Route.Hint` is an opaque value for custom balancers, for example a vshard
call policy:

```go
// Nearest is a route hint: send the request to the instance of this data
// center if there is one.
type Nearest struct {
	DC string
}

type hintBalancer struct{}

func (hintBalancer) Build(s pool.Snapshot[Meta]) pool.Picker {
	return hintPicker{states: s.Instances}
}

type hintPicker struct {
	states []pool.InstanceState[Meta]
}

func (p hintPicker) Plan(info pool.PickInfo) iter.Seq[pool.Candidate] {
	return func(yield func(pool.Candidate) bool) {
		hint, _ := info.Route.Hint.(Nearest)
		// The instances of the hinted data center go first.
		for _, near := range []bool{true, false} {
			for _, st := range p.states {
				if (st.Meta.DC == hint.DC) != near {
					continue
				}
				if info.Route.Mode == pool.ModeRW && st.Role != pool.RoleMaster {
					continue
				}
				if !yield(pool.Candidate{Name: st.Name}) {
					return
				}
			}
		}
	}
}
```

```go
fut := p.DoRoute(req, pool.Route{Mode: pool.ModeAny, Hint: Nearest{DC: "dc2"}})
```

A picker may also implement `FirstPicker`: `First(info)` returns the candidate
that `Plan` would yield first. `Pool.Do` uses it if it is implemented and
falls back to `Plan` when the first candidate has no live connection. `Plan`
allocates because its iterator escapes through an interface; `First` does not
have to.

A balancer may implement `Reporter`; `Pool.Report(name, outcome)` forwards
application-level outcomes to it, for example to put an instance into
backoff. The built-in balancers do not implement it.

A balancer can be tried without a pool: build a picker for a hand-made
snapshot and look at its plans (see `ExamplePriority_plan` and
`ExampleBalancer`).

### Plans for callers with retries

The pool does not retry requests: it does not know whether a request is
idempotent. A caller that owns retries, such as a vshard router, takes a plan
bound to one snapshot and goes along it on errors that are safe to retry:

```go
plan, err := p.Plan(pool.Route{Mode: pool.ModePreferRO})
if err != nil {
	return err // ErrClosed, ErrDeactivated or ErrMultipleMasters.
}
for attempt := range plan {
	data, err := attempt.Doer.Do(tarantool.NewCallRequest("get")).Get()
	var clientErr tarantool.ClientError
	if errors.As(err, &clientErr) {
		// A network or timeout error: a read is safe to retry on the next
		// candidate.
		continue
	}
	fmt.Println(attempt.Name, data, err)
	return nil
}
return pool.ErrNoInstance
```

`Plan` yields only instances with a live connection in its snapshot. An empty
plan is not an error, so the caller decides what to return.

## State, events and waiting

### Health

| Health | Meaning |
|---|---|
| `HealthConnecting` | The first connection attempt has not finished yet (also after `Activate`, until the next attempt finishes). |
| `HealthReady` | The instance is connected, its role is known and `Opts.OnConnect` succeeded. |
| `HealthDown` | At least one attempt was made and the instance is unavailable now; `Err` holds the reason. The pool keeps reconnecting. |
| `HealthParked` | The pool is deactivated and does not connect to the instance on purpose. |

Only ready instances of an active pool receive requests. A ready instance may
be [fenced](#fencing): it stays connected, but routed requests bypass it.

### Instance state and summary

`Instances()` returns a consistent snapshot of all instances sorted by name,
`Instance(name)` returns one of them. Every `InstanceState` is an immutable
value:

* `Name`, `Meta`;
* `Role`: the actual role reported by the instance, `RoleUnknown` unless the
  instance is ready;
* `Health`, `Err`: the last connection or role check error, or the error
  that has fenced the instance;
* `Since`: the time of the last change of `Role` or `Health`;
* `Fenced`, `FencedUntil`: whether the ready instance is
  [fenced](#fencing) and when the fence expires;
* `Attempts`: the total number of connection attempts;
* `Failures`: consecutive failed connection attempts and role checks, reset
  when the instance becomes ready;
* `ConnectedAt`: the time of the last successful connection, zero if there
  was none;
* `CheckLatency`: the duration of the last role check, a rough round-trip
  time estimate;
* `InFlight`: requests sent to the ready instance and not completed yet,
  including the pool's own role checks;
* `Server`: the server side of the current connection; for now only the
  negotiated `Protocol` information.

`InFlight` and `CheckLatency` change too often to publish a snapshot on every
change, and so do `Attempts`, `Failures` and `Err` while an instance is down:
every failed connection attempt changes them. They are read from the
connection and the instance when the state is requested by `Instances`,
`Instance` and `Summary`. In events, balancer snapshots and `WaitFor`
conditions `InFlight` is zero and the others are the ones of the last state
change. `InFlight` may lag behind a completed future for a moment.

`Summary()` aggregates the state: `Total`, `Ready` (fenced instances
included), `Fenced`, `Connecting`, `Down`, `Parked`, the total `InFlight` and
the names of ready `Masters`. More than one
master is a reason to check the cluster.

`IsReady(mode)` reports whether a ready instance that is not fenced can serve
the mode now. The
result may be stale right after the call: use it for readiness probes, not to
decide whether to send a request.

### Events

`Subscribe(fn)` registers a callback for changes of instance states and
returns a function that cancels the subscription.

| Kind | When |
|---|---|
| `EventAdded` | An instance is added. `Old` is zero. |
| `EventReady` | An instance becomes ready. |
| `EventRoleChanged` | A ready instance changes its role. |
| `EventMetaChanged` | Instance metadata is updated. |
| `EventDown` | An instance becomes unavailable (once per outage, not on every failed attempt). |
| `EventParked` | An instance is parked by `Deactivate`. |
| `EventRemoved` | An instance is removed. `New` is the last known state. |
| `EventFenced` | A ready instance is fenced. An instance that is fenced as soon as it connects gets `EventReady` with `New.Fenced` set instead. |
| `EventUnfenced` | The fence of an instance has expired or a probe has succeeded. |

```go
cancel := p.Subscribe(func(ev pool.Event[Meta]) {
	log.Printf("%s in %s: %s, %s -> %s", ev.Name, ev.New.Meta.DC, ev.Kind,
		ev.Old.Health, ev.New.Health)
})
defer cancel()
```

Every subscriber has its own queue and goroutine. Callbacks of one subscriber
are called sequentially in the order of events, and a slow callback delays
only its own subscriber. The queue is not bounded, so no event is dropped; a
subscriber that falls behind can resync from `Instances` at any time. The
cancel function drops pending events and may be called from the callback.
`Close` and `Shutdown` let subscribers deliver pending events but do not wait
for them.

### Waiting for conditions

`WaitFor(ctx, cond)` waits until `cond` is true for the pool state. The
condition is rechecked on every published change of an instance state. It
returns `ctx.Err()` when the context expires and `ErrClosed` if the pool is
closed. Ready-made conditions:

* `AllSettled`: every instance has finished at least one connection attempt;
* `AllReady`: every instance is ready (false for an empty pool);
* `HasMaster`: there is a ready master;
* `Quorum[M](n)`: at least `n` instances are ready.

A custom condition receives the same states as `Instances`, but without live
values: `InFlight` is zero, and `CheckLatency`, `Attempts`, `Failures` and
`Err` are not fresh, because changes of these values are not published and
would not wake `WaitFor`.

```go
// Wait for two ready instances in dc1.
err := p.WaitFor(ctx, func(states iter.Seq[pool.InstanceState[Meta]]) bool {
	n := 0
	for st := range states {
		if st.Meta.DC == "dc1" && st.Health == pool.HealthReady {
			n++
		}
	}
	return n >= 2
})
```

`WaitReady(ctx, mode)` waits until a ready instance can serve the mode and the
route policies (a parked pool, `MultiMasterReject`) allow it.
`WaitInstance(ctx, name)` waits until the named instance is ready.

## Composition

* `Add(inst)` adds an instance and starts connecting to it in background. It
  fails with `ErrInstanceExists`, `ErrInvalidInstance` or `ErrClosed`.
* `Remove(ctx, name)` removes an instance at once (`EventRemoved`) and closes
  its connection gracefully. It waits for that until `ctx` expires and then
  closes the connection immediately.
* `UpdateMeta(name, meta)` replaces metadata without reconnecting; the
  balancer gets a new snapshot.
* `Replace(ctx, inst)` replaces the instance configuration and reconnects.
* `Reconcile(ctx, instances, needReplace)` makes the pool composition equal to
  `instances`: new instances are added and missing ones are removed. For an
  existing instance `Replace` is called if `needReplace(prev, next)` reports
  true, otherwise `UpdateMeta`. A nil `needReplace` never replaces. The pool
  cannot compare dialers itself, so the caller decides what requires a
  reconnection. Errors of the individual changes are joined.

```go
// Reconnect only if the address has changed; new metadata is applied
// without reconnecting.
address := func(inst pool.Instance[Meta]) string {
	d, _ := inst.Dialer.(tarantool.NetDialer)
	return d.Address
}
err := p.Reconcile(ctx, instances, func(prev, next pool.Instance[Meta]) bool {
	return address(prev) != address(next)
})
```

Metadata is shared with balancers, subscribers and readers of the pool state
without copying. If `M` holds maps, slices or pointers, do not modify them
after passing `Meta` to the pool: pass a new value to `UpdateMeta` instead.

## Roles

### Role detection

Roles are detected by the default monitor, `DetectorMonitor`, with
`Opts.Detector`, `BoxStatusDetector` by default (see [Monitors](#monitors)
for the general mechanism):

* right after a connection is established and then every `Opts.CheckInterval`
  (1 second by default), the pool checks the role. The check reads
  `box.status` with `IPROTO_WATCH_ONCE`, or calls `box.info` on old instances;
  every check is limited by `Opts.CheckTimeout` (1 second by default);
* if the instance supports watchers, the pool also subscribes to
  `box.status` and applies a pushed role change at once, without waiting for
  the next check;
* a failed check or an instance whose status is not `running` makes the
  instance down; the pool closes the connection and reconnects later.

Checks run in the monitor goroutine of the instance, without pool locks, so a
hung instance goes down after `CheckTimeout` and does not affect the others.

`Refresh(name)` asks the monitor of the instance for an immediate check, for
example after a `NON_MASTER` error. It does not wait for the check.

A custom detector implements `RoleDetector`:

```go
type RoleDetector interface {
	Detect(ctx context.Context, conn *tarantool.Connection) (Role, error)
}
```

It may also implement `RoleWatcher` to receive role changes as they happen.
`WatchRole` returns `ErrWatchUnsupported` if the connection cannot push
notifications; the pool then relies on periodic checks only.

### Monitors

A detector answers one question: the role. `Opts.Monitor` answers the whole
question of whether requests may go to a connected instance. The pool runs a
monitor for every new connection, after `Opts.OnConnect`, and stops it with
the connection:

```go
type Monitor interface {
	Run(ctx context.Context, v MonitorView) error
}

type MonitorView interface {
	Name() string
	Conn() *tarantool.Connection
	Set(s Status)                     // the first call makes the instance ready
	Refresh() <-chan struct{}         // Pool.Refresh
	ObserveResults(fn func(err error)) // the results of requests, opt-in
	Logger() *slog.Logger
}

type Status struct {
	Role        Role
	Fenced      bool      // bypass the instance without a reconnection
	FencedUntil time.Time // informational
	Err         error     // the reason of the fence
	Latency     time.Duration
}
```

* The instance is ready with the first `Set`. A change of `Set` is visible to
  routing when it returns, so a monitor may fence an instance from the
  goroutine of a request.
* `Fenced` excludes the instance from routing and keeps its connection, as
  [Fencing](#fencing) does, until the monitor reports a status without it.
* An error returned by `Run` makes the instance down: the pool closes the
  connection and reconnects later. `Run` must return soon after its context is
  canceled: the pool waits for it before it reconnects, parks or removes the
  instance, or closes.
* `ObserveResults` makes the pool wrap the futures of requests to the
  connection and pass their results to the monitor. Without it requests cost
  nothing extra.

`DetectorMonitor` is the default monitor; `Opts.Detector` and `Opts.Monitor`
are mutually exclusive. A monitor may wrap another one and pass it a view
whose `Set` adds its own state. For example, a monitor that fences the
instances of a cluster that broadcasts it is passive, with the role from the
default monitor:

```go
type passiveMonitor struct{ inner pool.Monitor }

func (m passiveMonitor) Run(ctx context.Context, v pool.MonitorView) error {
	pv := &passiveView{MonitorView: v}
	w, err := v.Conn().NewWatcher("cluster.status", func(ev tarantool.WatchEvent) {
		pv.setPassive(ev.Value == "passive")
	})
	if err != nil {
		return err
	}
	defer w.Unregister()
	return m.inner.Run(ctx, pv)
}

// passiveView.Set remembers the status of the inner monitor and passes it on
// with Fenced set while the cluster is passive; setPassive passes the last
// status again.

p, err := pool.New(pool.Opts[Meta]{
	Monitor: passiveMonitor{inner: pool.DetectorMonitor{}},
}, instances...)
```

The full version is `passiveMonitor` in `monitor_test.go`.

### Multiple masters

`Opts.MultipleMasters` defines what happens when the pool sees more than one
ready master:

* `MultiMasterAllow` (default, as in the v3 pool): write requests go to any of
  the masters;
* `MultiMasterReject`: write routes fail with `ErrMultipleMasters` until only
  one master remains.

A fenced master is still a master of the cluster: it counts for the policy.

With `MultiMasterReject` the check applies to routes with `ModeRW` and
`ModePreferRW` in `Do`, `DoRoute`, `Doer`, `Plan`, `NewStream`, `NewPrepared`,
`IsReady` and `WaitReady` (and so `Activate`, which waits for a master). It
does not apply to `DoOn` and to requests bound to a connection
(`tarantool.ConnectedRequest`, such as requests of a prepared statement): such
a request goes to its connection, because its route was checked when the
statement was created. Only the pool state (closed or deactivated) applies to
it.

## Fencing

An instance may be connected and healthy but refuse to serve requests, for
example an instance of a passive geo-replicated cluster, or an instance of an
active cluster that has lost its coordinator and considers itself passive.
The instance decides it by itself and rejects reads and writes with an error;
the application learns it only from that error. `Opts.Fence` makes the pool
bypass such an instance without a reconnection:

```go
isPassive := func(err error) bool {
	var se tarantool.ServerError
	return errors.As(err, &se) && strings.Contains(se.Msg, "cluster is passive")
}

p, err := pool.New(pool.Opts[Meta]{Fence: pool.FenceOpts{
	IsFenced: isPassive,
	// 1s, 2s, 4s and so on while the instance keeps rejecting requests.
	Backoff: pool.ExponentialBackoff{Min: time.Second, Max: time.Minute},
	// Optional: checks a fenced instance instead of a request, see below.
	Probe: func(ctx context.Context, conn *tarantool.Connection) error {
		_, err := conn.Do(tarantool.NewCallRequest("app.check_serving").
			Context(ctx)).Get()
		return err
	},
}}, instances...)
```

* The pool wraps the futures of requests. When a request fails with an error
  for which `IsFenced` reports true, the instance that served it is fenced:
  it stays ready and connected, but `Do`, `DoRoute`, `Doer`, `Plan`,
  `NewStream` and `NewPrepared` bypass it, as they bypass an instance that is
  down. Reads go to other replicas, `ModePreferRO` falls back to the master,
  and the cluster stays where it is.
* A fence lasts for `Backoff.Next(n)`, where `n` is the number of the
  fencing in a row (`ExponentialBackoff` from 1s to 30s by default). Then the
  instance returns to routing, and the next request checks it again: an
  instance that keeps rejecting requests gets almost none of them. A request
  that succeeds ends the series.
* With `Probe` the pool checks the instance itself when a fence expires and
  extends the fence on an error of `IsFenced`, so requests do not reach the
  instance until it serves them. A new connection is probed as well before it
  gets requests: an instance that rejects requests is ready and fenced from
  the start. `Probe` is limited by `Opts.CheckTimeout`. Pick a request that
  fails with the same error as the requests of the application do.
* `DoOn` and requests bound to a connection that are sent through the pool,
  such as executions of a prepared statement, still reach a fenced instance,
  and their errors fence it too. Requests of a stream go to its connection
  directly: the pool does not see them.
* A fence lasts while the connection does: an instance that goes down or is
  parked is not fenced when it connects again.
* The state is visible in `InstanceState.Fenced` and `FencedUntil`,
  `Summary.Fenced`, `EventFenced` and `EventUnfenced`, and in the logs.
  `IsReady`, `WaitReady` and `HasMaster` do not count fenced instances.

A pool learns about fencing only from results that are read: `Get`,
`GetTyped` and `GetResponse` of the futures. A future that is only released
or waited for by `WaitChan` is not seen. Without `Opts.Fence` futures are
not wrapped and requests cost nothing extra; with it every routed request
allocates one wrapper.

Fencing by errors works on top of `Opts.Monitor`: the instance is fenced if
either the monitor or the errors fence it, and the probes and the timers of
fences run in the monitor goroutine of the instance, so `Close` waits for
them. When instances can publish their state, for example by
`box.broadcast`, a [monitor](#monitors) is a better source than errors.
Fencing covers the case when the only signal is the error.

## Watchers

`NewWatcher(key, callback, mode)` creates a watcher for an event key on the
ready instances that match the mode:

* `ModeRW`: masters;
* `ModeRO`: replicas;
* `ModeAny`, `ModePreferRW`, `ModePreferRO`: all ready instances.

The pool registers the watcher on instances that become ready or change their
role later and unregisters it on instances that leave the mode. So a watcher
with `ModeRW` follows the master after a failover. Instances without watchers
support are skipped.

```go
watcher, err := p.NewWatcher("config.updated", func(ev tarantool.WatchEvent) {
	log.Printf("from %s: %v", ev.Conn.Addr(), ev.Value)
}, pool.ModeRW)
if err != nil {
	return err
}
defer watcher.Unregister()
```

The registration is asynchronous: it is done by the goroutines that serve the
instances, so `NewWatcher` returns before the watcher is registered anywhere.
Watcher registration, acknowledgements and unsubscriptions on pool connections
do not consume request slots from `RateLimit`.

The callback receives events of each connection separately; use
`WatchEvent.Conn` to tell them apart. The watcher stays registered until
`Unregister`, even if the pool is deactivated: it is registered again after
`Activate`. Calling `Unregister` from the callback leads to a deadlock, as for
`tarantool.Connection.NewWatcher`.

## Lifecycle

### Connecting

Each instance is served by its own goroutine. A connection attempt is limited
by `Opts.ConnectTimeout` (5 seconds by default). The limit bounds the whole
`tarantool.Connect`: dialing, the greeting, authentication, protocol
negotiation and schema loading. After a failure the pool waits according to
`Opts.Reconnect`, `ExponentialBackoff` from 100 ms to 1 s by default. The
limit is short on purpose: the pause grows during an outage, so a long limit
delays the return of a restarted instance by up to the limit.

`Opts.OnConnect` is called for every new connection before it receives
requests, for example to check that the instance behind the address is the
expected one. An error rejects the connection, and the pool retries later.

```go
checkName := func(ctx context.Context, name string, conn *tarantool.Connection) error {
	req := tarantool.NewEvalRequest("return box.info.name").Context(ctx)
	var actual []string
	if err := conn.Do(req).GetTyped(&actual); err != nil {
		return err
	}
	if len(actual) != 1 || actual[0] != name {
		return fmt.Errorf("instance %q is %v", name, actual)
	}
	return nil
}

p, err := pool.New(pool.Opts[Meta]{OnConnect: checkName}, instances...)
```

`Opts.Logger` receives pool logs (discarded by default) and is also passed to
connections of instances without their own `tarantool.Opts.Logger`. The pool
logs changes an operator needs to see, with the `LogMsg*` messages and the
`LogKey*` attribute keys, so logs can be filtered by them:

| Level | Message | When |
|-------|---------|------|
| Warn | `LogMsgInstanceDown` | an instance becomes unavailable, with the reason |
| Debug | `LogMsgInstanceStillDown` | every next failed attempt, with the number of failures |
| Info | `LogMsgInstanceRecovered` | an unavailable instance is ready again, with the downtime |
| Debug | `LogMsgInstanceReady` | an instance is ready for the first time or after `Activate` |
| Info | `LogMsgRoleChanged` | a ready instance changes its role |
| Warn | `LogMsgInstanceFenced` | an instance is fenced, with the error and `LogKeyFencedFor` |
| Debug | `LogMsgInstanceStillFenced` | the next fencing in a row, or a probe extends the fence |
| Debug | `LogMsgInstanceFenceExpired` | a fence expires without a probe: the next request checks the instance |
| Info | `LogMsgInstanceUnfenced` | a request or a probe to a fenced instance has succeeded |
| Warn | `LogMsgMultipleMasters` | more than one ready master appears, with their names |
| Info | `LogMsgMultipleMastersResolved` | at most one ready master remains |
| Info | `LogMsgInstanceAdded`, `LogMsgInstanceRemoved` | `Add` and `Remove` |
| Info | `LogMsgPoolDeactivated`, `LogMsgPoolActivated`, `LogMsgPoolClosed` | the pool lifecycle |

An outage is logged once when it starts and once when it ends, not on every
attempt, and so is a series of fencings. Records of an instance have the `LogKeyInstance` name and the
`LogKeyAddress` of its last connection.

### Deactivate and Activate

`Deactivate(ctx)` parks the pool: new requests fail with `ErrDeactivated`,
connections are closed gracefully and the pool does not reconnect until
`Activate`. It waits until every instance is parked or `ctx` expires. A parked
pool keeps its composition, subscribers and watchers.

`Activate(ctx)` resumes a parked pool: instances become connecting again. It
waits until a master is ready or `ctx` expires. A fenced master counts: the
pool is connected, and whether the cluster serves requests is up to the
cluster.

A `Switch` does both for the pools of passive clusters.

### Close and Shutdown

* `Close()` closes all connections immediately and stops the pool, including
  connections that are being closed gracefully after `Remove` or
  `Deactivate`.
* `Shutdown(ctx)` closes all connections gracefully: it waits for in-flight
  requests until `ctx` expires and then closes the rest immediately.

After either call requests fail with `ErrClosed`. `Remove` also closes the
connection of the removed instance gracefully, see
[Composition](#composition).

## Switching between clusters

A `Switch[T]` routes calls to one active target out of several, for example
to one of geo-replicated clusters where only one is active. A target may be a
pool, a vshard router, a crud client or anything else. The switch never
decides which target is active by itself: an `ActiveSource` reports it.

```go
dc1, _ := pool.New(pool.Opts[Meta]{},
	pool.Instance[Meta]{Name: "dc1-a", Dialer: dialer("10.0.1.1:3301")})
dc2, _ := pool.New(pool.Opts[Meta]{},
	pool.Instance[Meta]{Name: "dc2-a", Dialer: dialer("10.0.2.1:3301")})

// A real application uses a source that follows the cluster federation
// status.
src := pool.NewManualSource("dc1")
sw, err := pool.NewSwitch(map[string]*pool.Pool[Meta]{"dc1": dc1, "dc2": dc2},
	src, pool.SwitchOpts[*pool.Pool[Meta]]{DrainTimeout: 5 * time.Second})
if err != nil {
	return err
}
defer func() { _ = sw.Close() }()

err = sw.Do(ctx, func(name string, p *pool.Pool[Meta]) error {
	_, err := p.Do(tarantool.NewPingRequest(), pool.ModeRW).Get()
	return err
})

// An operator moves the traffic.
src.Set("dc2")
```

**Sources.** `ActiveSource.Watch(ctx, update)` reports the active target and
then every change until `ctx` is done; `ok` is false when no target is active.
`Recheck()` asks the source to check the state at once. `ManualSource` is
controlled by `Set(name)`; an empty name means no active target. A source may
implement `SwitchSignaler`: if a callback of `Switch.Do` returns an error for
which `IsSwitchSignal` reports true (for example, "DML is blocked, cluster is
passive"), `Do` calls `Recheck` without waiting for the next poll. A source
may implement `ErrorReporter` to receive every error of `Switch.Do` and of
`GeoPool` requests together with the target that served the call.
`FailoverSource` follows the fenced instances of the pools, see
[below](#failover-by-the-errors-of-passive-clusters).

**Targets.** If a target implements `Switchable` (`Pool` does), the switch
activates it before it becomes active and parks it with `Deactivate` when it
is not. Otherwise `SwitchOpts.Ready`, if set, checks the target before it
becomes active; `Ready` is not called for `Switchable` targets. An activation
is limited by `SwitchOpts.ActivateTimeout` (30 seconds by default). If it
fails, subscribers get a `SwitchEvent` with `Err`, the switch stays without an
active target and retries in a second while the source points to the target.
No target is active until the source reports one, and targets are parked only
while some other target is active: the pools of passive clusters keep
connecting until the first activation.

**Leases.** `Acquire(ctx)` returns the active target and a `release` function
that must be called when the work with the target is done. `Do(ctx, fn)`
acquires, calls `fn` and releases. A transaction or a stream should be used
inside one `Do` or one lease, so it does not move between clusters. For
asynchronous work release the target after the future is done:

```go
_, p, release, err := sw.Acquire(ctx)
if err != nil {
	return err
}
fut := p.Do(tarantool.NewPingRequest(), pool.ModeRW)
go func() {
	defer release()
	_, _ = fut.Get()
}()
```

**Switching order.** When the source moves from A to B:

1. The switch stops handing out A: new calls wait or fail as when no target
   is active.
2. It waits for the releases of A, up to `SwitchOpts.DrainTimeout` (10 seconds
   by default). Subscribers get `SwitchEvent{From: "A"}`.
3. It activates B and publishes it. Subscribers get `SwitchEvent{To: "B"}`.
4. It parks A after the last release of A, however long it takes; the
   `Deactivate` call itself is limited by `DrainTimeout`. A failed parking is
   retried after a delay of one second.

So the next target is published at most `DrainTimeout` (plus its activation
time) after the switch, and a target that is still in use is never parked.

**No active target.** While the source reports no active target (for example,
a federation is switching), the targets are kept as they are, so the previous
one may become active again. `Acquire` and `Do` fail with
`ErrNoActiveCluster`, or wait for an active target until `ctx` expires if
`SwitchOpts.WaitForActive` is set. `WaitActive(ctx)` waits for an active
target in any case, and `Active()` returns it without waiting. A source that
reports an unknown target leaves the switch without an active target, and
subscribers get an event with `ErrUnknownTarget`.

**Events.** `Subscribe(fn)` registers a callback for `SwitchEvent`s. Callbacks
are called sequentially from the goroutine that performs switching.

**Closing.** `Close()` stops following the source. After it `Acquire`, `Do`
and `WaitActive` fail with `ErrClosed`; targets acquired before stay usable
until released. `Close` does not close or park the targets: close them
yourself.

### GeoPool

A `GeoPool[M]` is a `Switch` over pools with the request methods of `Pool`:
the code that sends requests does not see the switching, and every request
goes to the pool that is active when it is sent.

```go
geo, err := pool.NewGeoPool(map[string]*pool.Pool[Meta]{"dc1": dc1, "dc2": dc2},
	src, pool.SwitchOpts[*pool.Pool[Meta]]{})
if err != nil {
	return err
}
defer func() { _ = geo.Close() }()

geo.Do(req1, pool.ModeRW) // The master of dc1.
// The source switches dc1 to dc2.
geo.Do(req2, pool.ModeRW) // The master of dc2.
```

`Pool` and `GeoPool` implement the `Requester` interface: `Do`, `DoRoute`,
`Doer`, `NewStream`, `NewPrepared`, `NewWatcher` and `IsReady`. Code that
depends on a `Requester` works with one cluster and with several alike.

* A request holds the active pool only while it is sent. The previous pool is
  parked gracefully, so requests sent to it still get their responses.
* Without an active pool, for example while the pools are being switched,
  requests fail with `ErrNoActiveCluster`. With `SwitchOpts.WaitForActive`
  they wait for an active pool until the request context is done; a request
  without a context waits without a limit.
* A stream or a prepared statement stays on the pool where it was created: a
  transaction must not move between clusters. After a switch its requests
  fail once that pool is parked; create a new one then.
* When a request result is read, `GeoPool` reports errors to an
  `ErrorReporter` once, including server errors in `GetResponse`. For a
  connection-bound request, such as a prepared statement execution, it
  reports the pool that owns the connection, even if another pool is active.
* A watcher follows the active pool: after a switch it is registered on the
  new pool, and the callback gets the current value from it, and it is
  unregistered on the previous one.
* `Switch()` returns the underlying switch for events, `Active` and
  `WaitActive`. `Close` stops the switch and does not close the pools.

### Failover by the errors of passive clusters

`FailoverSource[M]` is a source for clusters that decide by themselves
whether they serve requests, when the application has no status to follow
and learns it only from the errors of requests. An operator switches the
clusters by `Set`, for example from an HTTP handler, and the source moves
away from a cluster that has become passive by itself.

```go
// The pools fence the instances that reject requests.
opts := pool.Opts[Meta]{Fence: pool.FenceOpts{IsFenced: isPassive, Probe: probe}}
dc1, _ := pool.New(opts, dc1Instances...)
dc2, _ := pool.New(opts, dc2Instances...)
pools := map[string]*pool.Pool[Meta]{"dc1": dc1, "dc2": dc2}

src, err := pool.NewFailoverSource(pools, []string{"dc1", "dc2"}, "dc1",
	pool.FailoverOpts{RetryAfter: 10 * time.Second, Logger: logger})
if err != nil {
	return err
}
geo, err := pool.NewGeoPool(pools, src, pool.SwitchOpts[*pool.Pool[Meta]]{})
if err != nil {
	return err
}

// The operator switches the clusters: POST /switch?to=dc2.
http.HandleFunc("POST /switch", func(w http.ResponseWriter, r *http.Request) {
	if err := src.Set(r.URL.Query().Get("to")); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
	}
})
```

* **A cluster is passive as a whole, not by one instance.** A single
  instance that has lost its coordinator is fenced by its pool, and its
  cluster stays active. The source moves away when `FailoverOpts.IsPassive`
  reports true for the `Summary` of the active pool: by default
  (`MostFenced`) when most of its ready instances are fenced. A cluster whose
  instances are down is not passive: it may be just unreachable from this
  application instance.
* **The next cluster is checked by its own responses.** The source tries the
  clusters in the given order. The pool of the next cluster is parked and
  knows nothing about it until the switch activates it; then its instances
  are fenced by the requests, or by `Probe` before any request.
* **No bouncing.** A cluster that has been found passive is not made active
  automatically for `FailoverOpts.RetryAfter` (5 seconds by default). If the
  next cluster is passive too, for example in the middle of a switchover when
  replication has not caught up yet, no cluster is active: requests fail with
  `ErrNoActiveCluster` or wait with `SwitchOpts.WaitForActive`. After
  `RetryAfter` the clusters are tried again. With `Probe` a passive cluster is
  found out before it gets a single request.
* **The operator decides.** `Set(name)` makes the cluster active at any
  time, forgets the clusters found passive and keeps the choice for
  `RetryAfter` even if the cluster turns out passive. `Set("")` makes no
  cluster active, and the source does not pick one by itself until the next
  successful `Set`. An unknown name returns `ErrUnknownTarget` without
  changing the state of the source.

Safety is the business of the clusters: they must reject the requests they
cannot serve, reads included. The source cares only about availability.
Application instances decide independently, so for a moment one of them may
send requests to the previous cluster and another one to the next; the
passive cluster rejects them.

The source logs `LogMsgFailoverPassive` when it leaves a passive cluster and
`LogMsgFailoverNoTarget` when every cluster is passive; the `Switch` logs and
events show the switching itself.

## Testing with pooltest

The `github.com/tarantool/go-tarantool/v3/x/pool/pooltest` package provides
fake instances that speak enough IPROTO for a pool, so code that uses the
pool can be tested without Tarantool. A fake instance:

* answers every request with an empty successful response, and `CALL` and
  `EVAL` with the result set by `SetResult`, or with the error set by
  `SetError`, for example the error of a passive cluster;
* reports its role through `box.status` (`SetReadOnly`), so the default
  detector works;
* delivers values of `Broadcast` to watchers;
* can be taken `Down` and `Up`;
* counts the served requests by type (`Served`) and open connections
  (`Conns`).

```go
func TestFailover(t *testing.T) {
	a := pooltest.NewInstance("a")
	b := pooltest.NewInstance("b")
	b.SetReadOnly(true)

	p, err := pool.New(pool.Opts[struct{}]{},
		pool.Instance[struct{}]{Name: "a", Dialer: a.Dialer()},
		pool.Instance[struct{}]{Name: "b", Dialer: b.Dialer()},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.WaitFor(ctx, pool.AllReady[struct{}]); err != nil {
		t.Fatal(err)
	}

	// Failover: b becomes the master.
	a.SetReadOnly(true)
	b.SetReadOnly(false)
	err = p.WaitFor(ctx, func(states iter.Seq[pool.InstanceState[struct{}]]) bool {
		for st := range states {
			if st.Name == "b" {
				return st.Role == pool.RoleMaster
			}
		}
		return false
	})
	if err != nil {
		t.Fatal(err)
	}

	_, _ = p.Do(tarantool.NewCallRequest("write"), pool.ModeRW).Get()
	if b.Served(iproto.IPROTO_CALL) != 1 {
		t.Fatal("the write has not reached the new master")
	}
}
```

## Migration from the pool package

### API mapping

| `pool` (v3) | `x/pool` |
|---|---|
| `pool.New(ctx, instances)`, `pool.NewWithOpts(ctx, instances, opts)` | `pool.New(opts, instances...)`, then `WaitReady` or `WaitFor`. `New` does not block on the network: right after it instances are connecting. |
| `pool.Instance{Name, Dialer, Opts}` | `pool.Instance[M]{Name, Dialer, Opts, Meta}`. Use `struct{}` for `M` if no metadata is needed. |
| `Opts.CheckTimeout`: the interval of role checks and reconnection attempts | `Opts.CheckInterval`: the interval of role checks of a ready instance. Pauses between connection attempts come from `Opts.Reconnect`. `Opts.CheckTimeout` is new: it limits a single role check. |
| `Opts.Handler` | `Opts.OnConnect` and `Subscribe`, see below. |
| `Opts.Logger` | `Opts.Logger`. The log group is `tarantool.xpool` instead of `tarantool.pool`. |
| — | `Opts.Balancer`, `Opts.Detector`, `Opts.Monitor`, `Opts.ConnectTimeout`, `Opts.MultipleMasters`. |
| `ModeAny`, `ModeRW`, `ModeRO`, `ModePreferRW`, `ModePreferRO` | The same names and meaning; `Mode` is `uint8` instead of `uint32`. |
| `RoleUnknown`, `RoleMaster`, `RoleReplica` | The same. |
| `Do(req, mode)` | `Do(req, mode)`, the same shape. `DoRoute(req, route)` takes a `Route`. |
| `DoOn(req, name)` | `DoOn(req, name)`. |
| `Add(ctx, instance)`: tries to connect once before it returns | `Add(inst)`: no context, connects in background. |
| `Remove(name)`: waits for the graceful close without a limit | `Remove(ctx, name)`: closes the connection immediately when `ctx` expires. |
| — | `UpdateMeta`, `Replace`, `Reconcile`. |
| `Info()`: `ConnectedNow`, `Role` and `Instance` per name | `Instances()`, `Instance(name)`, `Summary()`. `ConnectedNow` is `Health == HealthReady`; dialers and connection options are not exposed. |
| `ConnectedNow(mode) (bool, error)` | `IsReady(mode) bool`. |
| `ConfiguredTimeout(mode)` | No equivalent. |
| `NewStream(mode)` | `NewStream(pool.Route{Mode: mode})`. |
| `NewPrepared(expr, mode)` | `NewPrepared(expr, pool.Route{Mode: mode})`. |
| `NewWatcher(key, callback, mode)` | `NewWatcher(key, callback, mode)`, the same signature; the registration is asynchronous. |
| `Close()` | `Close()`. It always returns nil. |
| `CloseGraceful()` | `Shutdown(ctx)`. |
| `Handler.Discovered`: may reject a connection | `Opts.OnConnect` rejects a new connection; `EventReady` and `EventRoleChanged` report it. |
| `Handler.Deactivated` | `EventDown`, `EventParked`, `EventRemoved` or `EventRoleChanged`. |
| `Pooler`, `TopologyEditor` interfaces | No equivalent. |
| `NewConnectorAdapter(pool, mode)` | No `tarantool.Connector` adapter; `Doer(route)` returns a `tarantool.Doer`. |
| — | `Plan`, `Report`, `Refresh`, `Subscribe`, `WaitFor`, `WaitReady`, `WaitInstance`, `Deactivate`, `Activate`, `Switch`. |

Before:

```go
p, err := pool.NewWithOpts(ctx, []pool.Instance{
	{Name: "a", Dialer: dialer("10.0.1.1:3301")},
	{Name: "b", Dialer: dialer("10.0.2.1:3301")},
}, pool.Opts{CheckTimeout: time.Second})
if err != nil {
	return err
}
defer func() { _ = p.CloseGraceful() }()

data, err := p.Do(tarantool.NewCallRequest("get"), pool.ModeRO).Get()
```

After:

```go
p, err := xpool.New(xpool.Opts[struct{}]{CheckInterval: time.Second},
	xpool.Instance[struct{}]{Name: "a", Dialer: dialer("10.0.1.1:3301")},
	xpool.Instance[struct{}]{Name: "b", Dialer: dialer("10.0.2.1:3301")},
)
if err != nil {
	return err
}
defer func() { _ = p.Shutdown(context.Background()) }()

if err := p.WaitReady(ctx, xpool.ModeRO); err != nil {
	return err
}
data, err := p.Do(tarantool.NewCallRequest("get"), xpool.ModeRO).Get()
```

### Errors

| `pool` (v3) | `x/pool` |
|---|---|
| `ErrNoRwInstance`, `ErrNoRoInstance`, `ErrNoHealthyInstance` from `Do`, `NewStream`, `NewPrepared` | `ErrNoInstance`, wrapped with the mode. |
| `ErrNoHealthyInstance` from `DoOn` | `ErrUnknownInstance` for an unknown name, `ErrInstanceNotReady` for an instance that is not ready. |
| `ErrExists`; an error for duplicate names in `New` | `ErrInstanceExists`. |
| `ErrClosed` | `ErrClosed`. |
| `ErrUnknownRequest` | `ErrUnknownInstance`: the connection of a `ConnectedRequest` is not a ready connection of the pool. |
| `ErrOptsReconnect`, `ErrOptsMaxReconnects`, `ErrOptsNotify` | `ErrInvalidInstance` with the details wrapped. |
| An error of `Remove` for an unknown name | `ErrUnknownInstance`. |
| `ErrWrongCheckTimeout` | No equivalent: zero or negative durations mean the defaults. |
| `ErrIncorrectResponse`, `ErrIncorrectStatus` | Not exported; the reason is in `InstanceState.Err`. |
| `ErrTooManyArgs`, `ErrContextCanceled` | No equivalent. |
| — | `ErrDeactivated`, `ErrMultipleMasters`, `ErrWatchUnsupported`, and `ErrNoActiveCluster`, `ErrUnknownTarget` of `Switch`. |

### Behavioural differences

* **No network calls under locks.** The v3 pool checks roles under its lock;
  `x/pool` checks them in the goroutine of each instance, limits every check
  by `Opts.CheckTimeout` and only applies the result under the lock. A hung
  instance goes down instead of blocking the pool.
* **The constructor does not wait.** The v3 pool tries to connect to all
  instances in `New` and `Add`. `x/pool` returns at once, and `Do` fails with
  `ErrNoInstance` until an instance is ready: wait with `WaitReady` or
  `WaitFor` first.
* **Readiness includes the role and `OnConnect`.** An instance receives
  requests only after its role is known and `OnConnect` succeeded.
* **Roles are pushed.** Role changes come from `box.status` pushes in
  addition to periodic checks, and `Refresh` triggers a check on demand.
* **Reconnection.** The v3 pool retries every `CheckTimeout` and relies on
  `tarantool.Opts.Timeout` to limit an attempt. `x/pool` uses an exponential
  backoff up to one second by default and limits an attempt by
  `Opts.ConnectTimeout`.
* **Logs.** The v3 pool logs a warning on every failed attempt while an
  instance is down. `x/pool` logs an outage once when it starts and once
  when it ends, and logs role changes and multiple masters as well; see
  [Connecting](#connecting).
* **Connection options.** As in the v3 pool, `tarantool.Opts.Reconnect`,
  `MaxReconnects` and `Notify` of an instance must be zero: the pool manages
  reconnection itself. `x/pool` also requires a non-empty name and a non-nil
  dialer.
* **Events are asynchronous.** `Handler` callbacks were called synchronously
  and `Discovered` was called again on every role change. Subscribers get
  events from their own goroutines and cannot reject a connection;
  `Opts.OnConnect` is called once per new connection.
* **New policies.** `MultiMasterReject` and parking (`Deactivate`) add the
  `ErrMultipleMasters` and `ErrDeactivated` errors. The default
  `MultiMasterAllow` behaves as the v3 pool.

## Known limitations

The prototype does not implement or simplifies the following:

* There is no `DoRetry` helper: a caller that retries requests goes along
  `Plan`.
* The pool never calls `Candidate.Done`: `tarantool.Future` has no completion
  hook. `Pool.Plan` passes it to callers as `Attempt.Done`.
* `ServerInfo` has only the protocol information, without the instance UUID,
  name or version.
* `Replace` is `Remove` followed by `Add`: subscribers get `EventRemoved` and
  `EventAdded`, and if `Remove` fails, the instance is not added back.
* `Reconcile` calls `UpdateMeta` for every existing instance that is not
  replaced, so it emits `EventMetaChanged` even if the metadata has not
  changed. It applies the changes one by one, not atomically.
* `Activate` always waits for a ready master (`ModeRW`).
* Fencing sees only the results that are read from futures.
* A monitor that never calls `Set` leaves its instance connecting: the pool
  does not limit the time to the first status.
* A connection has a single observer of results: `ObserveResults` replaces
  the previous one. A monitor that wraps another one chains them itself, as
  fencing does.
* `FailoverSource` knows only the pools of this application instance: other
  application instances may decide differently for a moment.
* An instance whose role check fails or whose status is not `running` is
  reconnected: its connection is closed immediately, not gracefully.
* `Opts.OnConnect` has no timeout of its own: its context is canceled only by
  `Remove`, `Close` or `Shutdown`, and a hung callback holds the instance
  (and `Deactivate`, which waits for it to be parked).
* `Switch` does not restart `ActiveSource.Watch` after it returns an error: it
  logs the error and keeps the last known state.
* `Switch` retries a failed activation and a failed parking after a fixed
  delay of one second, and calls its subscribers synchronously.

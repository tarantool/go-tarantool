package pool

import (
	"context"
	"maps"
	"sync"

	"github.com/tarantool/go-tarantool/v3"
)

// Requester sends requests by routes. Pool and GeoPool implement it, so code
// that depends on a Requester works with a single cluster and with several
// geo-replicated ones alike.
type Requester interface {
	// Do sends the request to an instance selected for the mode.
	Do(req tarantool.Request, mode Mode) tarantool.Future
	// DoRoute sends the request to an instance selected for the route.
	DoRoute(req tarantool.Request, r Route) tarantool.Future
	// Doer returns a tarantool.Doer that sends requests by the route.
	Doer(r Route) tarantool.Doer
	// NewStream creates a stream on an instance selected for the route.
	NewStream(r Route) (*tarantool.Stream, error)
	// NewPrepared prepares the statement on an instance selected for the
	// route.
	NewPrepared(expr string, r Route) (*tarantool.Prepared, error)
	// NewWatcher creates a watcher for the key on the instances that match
	// the mode.
	NewWatcher(key string, callback tarantool.WatchCallback,
		mode Mode) (tarantool.Watcher, error)
	// IsReady reports whether a ready instance can serve the mode now.
	IsReady(mode Mode) bool
}

var (
	_ Requester = (*Pool[struct{}])(nil)
	_ Requester = (*GeoPool[struct{}])(nil)
)

// GeoPool sends requests to the active pool out of several, for example to
// the active one of geo-replicated clusters. It is a Switch over pools with
// the request methods of Pool: the switching happens in background, and a
// request goes to the pool that is active when it is sent.
//
//	geo.Do(req1, pool.ModeRW) // The master of dc1.
//	// The source switches dc1 to dc2.
//	geo.Do(req2, pool.ModeRW) // The master of dc2.
//
// A request is sent while the pool is held by a lease, and the lease is
// released right after sending: the previous pool is parked gracefully, so
// the requests sent to it still get their responses.
//
// Experimental: see the package documentation.
type GeoPool[M any] struct {
	sw    *Switch[*Pool[M]]
	pools map[string]*Pool[M]
	// report is set if the source wants the errors of calls: the futures
	// of requests are wrapped to pass the errors to it.
	report bool
}

// NewGeoPool creates a GeoPool over the named pools. The source reports the
// active one, as for NewSwitch; the options configure the switch.
func NewGeoPool[M any](pools map[string]*Pool[M], src ActiveSource,
	opts SwitchOpts[*Pool[M]]) (*GeoPool[M], error) {
	sw, err := NewSwitch(pools, src, opts)
	if err != nil {
		return nil, err
	}
	return &GeoPool[M]{sw: sw, pools: maps.Clone(pools), report: sw.reports()}, nil
}

// Switch returns the switch of the pool, for example to subscribe to
// switching events or to wait for an active pool.
func (g *GeoPool[M]) Switch() *Switch[*Pool[M]] {
	return g.sw
}

// Close stops following the source, as Switch.Close does. It does not close
// the pools: close them yourself.
func (g *GeoPool[M]) Close() error {
	return g.sw.Close()
}

// Do sends the request to an instance of the active pool selected for the
// mode.
func (g *GeoPool[M]) Do(req tarantool.Request, mode Mode) tarantool.Future {
	return g.DoRoute(req, Route{Mode: mode})
}

// DoRoute sends the request to an instance of the active pool selected for
// the route.
//
// Without an active pool, for example while the pools are being switched,
// the request fails with ErrNoActiveCluster. With SwitchOpts.WaitForActive
// it waits for an active pool until the request context is done; a request
// without a context waits without a limit.
//
// A request bound to a connection, such as an execution of a prepared
// statement, goes to the pool of its connection, which may be not the
// active one.
//
// If the source of the switch implements ErrorReporter or SwitchSignaler,
// the error of the request is reported to it with the name of the pool
// when the error is read from the future, so an error of a passive cluster
// may switch the active pool.
func (g *GeoPool[M]) DoRoute(req tarantool.Request, r Route) tarantool.Future {
	if cr, ok := req.(tarantool.ConnectedRequest); ok {
		return g.doConnected(req, cr, r)
	}

	name, p, release, err := g.acquire(req.Ctx())
	if err != nil {
		return tarantool.NewFutureWithErr(req, err)
	}
	defer release()
	fut := p.DoRoute(req, r)
	if !g.report {
		return fut
	}
	return &geoFuture[M]{Future: fut, geo: g, target: name}
}

// geoFuture reports the error of a request to the source of the switch once,
// when the error is read.
type geoFuture[M any] struct {
	tarantool.Future

	geo    *GeoPool[M]
	target string
	once   sync.Once
}

func (f *geoFuture[M]) Get() ([]any, error) {
	data, err := f.Future.Get()
	f.reportErr(err)
	return data, err
}

func (f *geoFuture[M]) GetTyped(result any) error {
	err := f.Future.GetTyped(result)
	f.reportErr(err)
	return err
}

func (f *geoFuture[M]) GetResponse() (tarantool.Response, error) {
	resp, err := f.Future.GetResponse()
	f.reportErr(err)
	return resp, err
}

func (f *geoFuture[M]) reportErr(err error) {
	if err != nil {
		f.once.Do(func() { f.geo.sw.report(f.target, err) })
	}
}

// doConnected sends a request bound to a connection to the pool that owns
// the connection. A closed connection of a pool that is parked after a
// switch is not owned by any pool anymore: the connection itself reports
// the error.
func (g *GeoPool[M]) doConnected(req tarantool.Request, cr tarantool.ConnectedRequest,
	r Route) tarantool.Future {
	conn := cr.Conn()
	for _, p := range g.pools {
		if p.owns(conn) {
			return p.DoRoute(req, r)
		}
	}
	if conn != nil && conn.ClosedNow() {
		return conn.Do(req)
	}
	return tarantool.NewFutureWithErr(req, ErrUnknownInstance)
}

// Doer returns a tarantool.Doer that sends requests by the route to the
// active pool.
func (g *GeoPool[M]) Doer(r Route) tarantool.Doer {
	return geoDoer[M]{geo: g, route: r}
}

type geoDoer[M any] struct {
	geo   *GeoPool[M]
	route Route
}

func (d geoDoer[M]) Do(req tarantool.Request) tarantool.Future {
	return d.geo.DoRoute(req, d.route)
}

// NewStream creates a stream on an instance of the active pool. The stream
// stays on that instance: a transaction must not move between clusters.
// After a switch the requests of the stream fail once the previous pool is
// parked; create a new stream then.
func (g *GeoPool[M]) NewStream(r Route) (*tarantool.Stream, error) {
	_, p, release, err := g.acquire(context.Background())
	if err != nil {
		return nil, err
	}
	defer release()
	return p.NewStream(r)
}

// NewPrepared prepares the statement on an instance of the active pool. As a
// stream, the statement stays on that instance.
func (g *GeoPool[M]) NewPrepared(expr string, r Route) (*tarantool.Prepared, error) {
	_, p, release, err := g.acquire(context.Background())
	if err != nil {
		return nil, err
	}
	defer release()
	return p.NewPrepared(expr, r)
}

// IsReady reports whether the active pool can serve the mode now.
func (g *GeoPool[M]) IsReady(mode Mode) bool {
	name, ok := g.sw.Active()
	return ok && g.pools[name].IsReady(mode)
}

// acquire returns the active pool and its name. ctx limits waiting for an
// active pool with SwitchOpts.WaitForActive; a nil ctx does not limit it.
func (g *GeoPool[M]) acquire(ctx context.Context) (string, *Pool[M], func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return g.sw.Acquire(ctx)
}

// NewWatcher creates a watcher for the key on the instances of the active
// pool that match the mode. The watcher follows the active pool: after a
// switch it is registered on the new pool, and the callback gets the current
// value from it, and it is unregistered on the previous one. Before a pool
// is active the watcher waits for one.
func (g *GeoPool[M]) NewWatcher(key string, callback tarantool.WatchCallback,
	mode Mode) (tarantool.Watcher, error) {
	w := &geoWatcher[M]{
		geo:      g,
		key:      key,
		callback: callback,
		mode:     mode,
		wake:     make(chan struct{}, 1),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	// Subscribe first: a switch between reading the active pool and the
	// subscription would be lost otherwise.
	w.cancel = g.sw.Subscribe(func(SwitchEvent) { w.signal() })
	w.signal()
	go w.run()
	return w, nil
}

// geoWatcher keeps a pool watcher on the active pool. Its own goroutine
// moves the pool watcher, so a slow callback, which an unregistration waits
// for, does not delay the switch coordinator that delivers switch events.
type geoWatcher[M any] struct {
	geo      *GeoPool[M]
	key      string
	callback tarantool.WatchCallback
	mode     Mode

	cancel func()
	wake   chan struct{}
	stop   chan struct{}
	once   sync.Once
	done   chan struct{}
}

func (w *geoWatcher[M]) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *geoWatcher[M]) run() {
	defer close(w.done)

	var (
		on      string
		watcher tarantool.Watcher
	)
	move := func(name string, ok bool) {
		if watcher != nil && (!ok || name != on) {
			watcher.Unregister()
			watcher, on = nil, ""
		}
		if ok && watcher == nil {
			pw, err := w.geo.pools[name].NewWatcher(w.key, w.callback, w.mode)
			if err == nil {
				watcher, on = pw, name
			}
		}
	}
	for {
		select {
		case <-w.stop:
			move("", false)
			return
		case <-w.wake:
			move(w.geo.sw.Active())
		}
	}
}

// Unregister stops following the active pool and unregisters the watcher.
func (w *geoWatcher[M]) Unregister() {
	w.once.Do(func() {
		w.cancel()
		close(w.stop)
	})
	<-w.done
}

package pool

import (
	"log/slog"
	"sync"

	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
)

// poolWatcher is a watcher registered on every ready connection whose role
// matches the mode. The pool keeps the set of connections up to date when
// instances connect, disconnect or change roles.
type poolWatcher struct {
	key      string
	callback tarantool.WatchCallback
	mode     Mode

	mu         sync.Mutex
	conns      map[*tarantool.Connection]tarantool.Watcher
	finished   chan struct{} // non-nil once Unregister starts
	unregister func(*poolWatcher)
}

var _ tarantool.Watcher = (*poolWatcher)(nil)

// Unregister unregisters the watcher on all connections. After the call the
// callback is not called anymore. Calling Unregister from the callback leads
// to a deadlock, as for tarantool.Connection.NewWatcher.
func (w *poolWatcher) Unregister() {
	w.mu.Lock()
	if w.finished != nil {
		w.mu.Unlock()
		<-w.finished
		return
	}
	w.finished = make(chan struct{})
	conns := w.conns
	w.conns = nil
	w.mu.Unlock()

	w.unregister(w)
	for _, cw := range conns {
		cw.Unregister()
	}
	close(w.finished)
}

// matches reports whether the watcher must be registered on a connection
// to an instance with the role. Prefer modes watch all instances.
func (w *poolWatcher) matches(role Role) bool {
	switch w.mode {
	case ModeRW:
		return role == RoleMaster
	case ModeRO:
		return role == RoleReplica
	case ModeAny, ModePreferRW, ModePreferRO:
		return true
	default:
		return false
	}
}

// watch registers the watcher on the connection if it is not registered
// yet. It must be called only by the goroutine that serves the instance and
// never from a watch callback of the same connection.
func (w *poolWatcher) watch(conn *tarantool.Connection) error {
	if !hasFeature(conn, iproto.IPROTO_FEATURE_WATCHERS) {
		return nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.finished != nil {
		return nil
	}
	if _, ok := w.conns[conn]; ok {
		return nil
	}
	cw, err := conn.NewWatcher(w.key, w.callback)
	if err != nil {
		return err
	}
	w.conns[conn] = cw
	return nil
}

// unwatch unregisters the watcher on the connection.
func (w *poolWatcher) unwatch(conn *tarantool.Connection) {
	w.mu.Lock()
	cw, ok := w.conns[conn]
	w.mu.Unlock()

	if ok {
		// Keep the watcher visible so a concurrent Unregister waits for
		// the same callback. Only this endpoint can register it again.
		cw.Unregister()
		w.mu.Lock()
		delete(w.conns, conn)
		w.mu.Unlock()
	}
}

// NewWatcher creates a watcher for the key on every ready instance that
// matches the mode: masters for ModeRW, replicas for ModeRO and all ready
// instances for other modes. The registration is asynchronous: it is done
// by the goroutines that serve the instances. The pool registers it on instances that become
// ready or change their role later and unregisters it on instances that
// leave the mode. Instances without watchers support are skipped.
//
// The callback receives events of each connection separately; use
// tarantool.WatchEvent.Conn to tell them apart. The watcher stays registered
// until Unregister is called, even if the pool is deactivated.
func (p *Pool[M]) NewWatcher(key string, callback tarantool.WatchCallback,
	mode Mode) (tarantool.Watcher, error) {
	w := &poolWatcher{
		key:        key,
		callback:   callback,
		mode:       mode,
		conns:      make(map[*tarantool.Connection]tarantool.Watcher),
		unregister: p.removeWatcher,
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == stateClosed {
		return nil, ErrClosed
	}
	p.watchers[w] = struct{}{}

	// The goroutine of every endpoint registers the watcher on its
	// connection. Only that goroutine watches or unwatches a connection, so
	// a registration cannot race with a role change or a disconnection.
	for _, e := range p.ends {
		select {
		case e.rewatch <- struct{}{}:
		default:
		}
	}
	return w, nil
}

func (p *Pool[M]) removeWatcher(w *poolWatcher) {
	p.mu.Lock()
	delete(p.watchers, w)
	p.mu.Unlock()
}

// syncWatchers registers or unregisters the pool watchers on the connection
// according to the instance role. It is called only by the goroutine that
// serves the instance, without the pool lock.
func (p *Pool[M]) syncWatchers(e *endpoint[M], conn *tarantool.Connection) {
	p.mu.Lock()
	role, current := e.st.Role, e.conn == conn
	watchers := make([]*poolWatcher, 0, len(p.watchers))
	for w := range p.watchers {
		watchers = append(watchers, w)
	}
	p.mu.Unlock()

	for _, w := range watchers {
		if current && w.matches(role) {
			if err := w.watch(conn); err != nil {
				p.log.Warn(LogMsgWatcherFailed, slog.String(LogKeyKey, w.key),
					slog.String(LogKeyInstance, e.inst.Name), slog.Any(LogKeyError, err))
			}
		} else {
			w.unwatch(conn)
		}
	}
}

// unwatchAll unregisters the pool watchers on the connection.
func (p *Pool[M]) unwatchAll(conn *tarantool.Connection) {
	p.mu.Lock()
	watchers := make([]*poolWatcher, 0, len(p.watchers))
	for w := range p.watchers {
		watchers = append(watchers, w)
	}
	p.mu.Unlock()

	for _, w := range watchers {
		w.unwatch(conn)
	}
}

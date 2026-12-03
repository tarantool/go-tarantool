package pool

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
)

// silentConn is a tarantool.Conn that completed the handshake and never
// answers requests. A tarantool.Connection over it is a real connection
// whose requests stay in flight until it is closed.
type silentConn struct {
	addr   string
	once   sync.Once
	closed chan struct{}
}

type fakeAddr string

func (a fakeAddr) Network() string { return "fake" }

func (a fakeAddr) String() string { return string(a) }

func (c *silentConn) Read([]byte) (int, error) {
	<-c.closed
	return 0, io.EOF
}

func (c *silentConn) Write(b []byte) (int, error) {
	select {
	case <-c.closed:
		return 0, io.ErrClosedPipe
	default:
		return len(b), nil
	}
}

func (c *silentConn) Flush() error { return nil }

func (c *silentConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func (c *silentConn) Greeting() tarantool.Greeting {
	return tarantool.Greeting{Version: "Tarantool 3.9.0 (Binary)"}
}

func (c *silentConn) ProtocolInfo() tarantool.ProtocolInfo {
	return tarantool.ProtocolInfo{
		Version:  6,
		Features: []iproto.Feature{iproto.IPROTO_FEATURE_WATCHERS},
	}
}

func (c *silentConn) Addr() net.Addr { return fakeAddr(c.addr) }

// silentDialer creates silent connections whose address is the instance
// name, so a detector can tell instances apart.
type silentDialer struct {
	name string
}

func (d silentDialer) Dial(context.Context, tarantool.DialOpts) (tarantool.Conn, error) {
	return &silentConn{addr: d.name, closed: make(chan struct{})}, nil
}

func silentInstance(name string) Instance[zone] {
	return Instance[zone]{
		Name:   name,
		Dialer: silentDialer{name: name},
		// A long timeout disables pings, so nothing is in flight unless a
		// test sends a request.
		Opts: tarantool.Opts{Timeout: time.Hour, SkipSchema: true},
	}
}

// scriptedDetector reports roles set by a test and lets it hold a check and
// push role changes.
type scriptedDetector struct {
	mu      sync.Mutex
	roles   map[string]Role
	updates map[string]func(Role, error)
	// hold, if set for an instance, blocks the next check until a value is
	// sent; the value is the role the check returns.
	hold    map[string]chan Role
	started chan string
}

var (
	_ RoleDetector = (*scriptedDetector)(nil)
	_ RoleWatcher  = (*scriptedDetector)(nil)
)

func newScriptedDetector(roles map[string]Role) *scriptedDetector {
	return &scriptedDetector{
		roles:   roles,
		updates: map[string]func(Role, error){},
		hold:    map[string]chan Role{},
		started: make(chan string, 16),
	}
}

func (d *scriptedDetector) Detect(ctx context.Context, conn *tarantool.Connection) (Role, error) {
	name := conn.Addr().String()

	d.mu.Lock()
	hold := d.hold[name]
	delete(d.hold, name)
	role := d.roles[name]
	d.mu.Unlock()

	if hold == nil {
		return role, nil
	}
	d.started <- name
	select {
	case role := <-hold:
		return role, nil
	case <-ctx.Done():
		return RoleUnknown, ctx.Err()
	}
}

func (d *scriptedDetector) WatchRole(conn *tarantool.Connection,
	update func(Role, error)) (func(), error) {
	name := conn.Addr().String()
	d.mu.Lock()
	d.updates[name] = update
	d.mu.Unlock()
	return func() {}, nil
}

// push delivers a role change as the instance would. The pool subscribes
// to pushes after it publishes the instance as ready, so push waits for the
// subscription instead of losing the change.
func (d *scriptedDetector) push(name string, role Role) {
	d.mu.Lock()
	d.roles[name] = role
	d.mu.Unlock()

	deadline := time.Now().Add(5 * time.Second)
	for {
		d.mu.Lock()
		update := d.updates[name]
		d.mu.Unlock()
		if update != nil {
			update(role, nil)
			return
		}
		if time.Now().After(deadline) {
			panic("the pool has not subscribed to role pushes of " + name)
		}
		time.Sleep(time.Millisecond)
	}
}

// tryPush delivers a role change if the pool is subscribed to the instance
// and only records the role otherwise. It never waits.
func (d *scriptedDetector) tryPush(name string, role Role) {
	d.mu.Lock()
	d.roles[name] = role
	update := d.updates[name]
	d.mu.Unlock()
	if update != nil {
		update(role, nil)
	}
}

// holdNext makes the next check of the instance wait for a role.
func (d *scriptedDetector) holdNext(name string) chan<- Role {
	ch := make(chan Role, 1)
	d.mu.Lock()
	d.hold[name] = ch
	d.mu.Unlock()
	return ch
}

var errDial = errors.New("dial failed")

// gateDialer fails every attempt after the gate is open.
type gateDialer struct {
	gate chan struct{}
}

func newGateDialer() *gateDialer {
	return &gateDialer{gate: make(chan struct{})}
}

func (d *gateDialer) open() { close(d.gate) }

func (d *gateDialer) Dial(ctx context.Context, _ tarantool.DialOpts) (tarantool.Conn, error) {
	select {
	case <-d.gate:
		return nil, errDial
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type eventLog struct {
	mu     sync.Mutex
	events []Event[zone]
}

func (l *eventLog) add(ev Event[zone]) {
	l.mu.Lock()
	l.events = append(l.events, ev)
	l.mu.Unlock()
}

func (l *eventLog) has(name string, kind EventKind) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, ev := range l.events {
		if ev.Name == name && ev.Kind == kind {
			return true
		}
	}
	return false
}

func testOpts() Opts[zone] {
	return Opts[zone]{
		Reconnect: ExponentialBackoff{Min: 10 * time.Millisecond, Max: 50 * time.Millisecond},
	}
}

func newTestPool(t *testing.T, names ...string) (*Pool[zone], *gateDialer) {
	t.Helper()

	d := newGateDialer()
	var insts []Instance[zone]
	for _, name := range names {
		insts = append(insts, Instance[zone]{Name: name, Dialer: d, Meta: zone{DC: "dc1"}})
	}
	p, err := New(testOpts(), insts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	return p, d
}

func waitCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func newSilentPool(t *testing.T, d *scriptedDetector, opts Opts[zone],
	names ...string) *Pool[zone] {
	t.Helper()
	opts.Detector = d
	if opts.CheckInterval == 0 {
		opts.CheckInterval = time.Hour
	}
	var insts []Instance[zone]
	for _, name := range names {
		insts = append(insts, silentInstance(name))
	}
	p, err := New(opts, insts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	require.NoError(t, p.WaitFor(waitCtx(t), AllReady[zone]))
	return p
}

func connOf(p *Pool[zone], name string) *tarantool.Connection {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e := p.ends[name]; e != nil {
		return e.conn
	}
	return nil
}

type zone struct {
	DC string
}

// closedConn returns a closed connection.
func closedConn(tb testing.TB) *tarantool.Connection {
	tb.Helper()
	conn, err := tarantool.Connect(context.Background(), silentDialer{name: "closed"},
		silentInstance("closed").Opts)
	if err != nil {
		tb.Fatal(err)
	}
	_ = conn.Close()
	return conn
}

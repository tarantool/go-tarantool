package pool_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/box"
	"github.com/tarantool/go-tarantool/v3/x/pool"
)

// Meta is user metadata of an instance.
type Meta struct {
	DC string
}

func dialer(addr string) tarantool.NetDialer {
	return tarantool.NetDialer{Address: addr, User: "test", Password: "test"}
}

// refusingDialer fails every attempt at once, like an instance that is down.
// The examples with an output use it to run without Tarantool.
type refusingDialer struct {
	addr string
}

func (d refusingDialer) Dial(context.Context, tarantool.DialOpts) (tarantool.Conn, error) {
	return nil, fmt.Errorf("dial %s: connection refused", d.addr)
}

// The pool connects in background; wait for what the application needs.
func Example() {
	p, err := pool.New(pool.Opts[Meta]{},
		pool.Instance[Meta]{Name: "a", Dialer: dialer("127.0.0.1:3301")},
		pool.Instance[Meta]{Name: "b", Dialer: dialer("127.0.0.1:3302")},
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = p.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Every instance is either connected or has failed at least once.
	_ = p.WaitFor(ctx, pool.AllSettled[Meta])
	for st := range p.Instances() {
		if st.Health != pool.HealthReady {
			fmt.Println("unavailable:", st.Name, st.Err)
		}
	}
	if sum := p.Summary(); sum.Ready == 0 {
		fmt.Println("no instances")
		return
	}

	data, err := p.Do(tarantool.NewPingRequest(), pool.ModeRW).Get()
	fmt.Println(data, err)
}

// WaitFor with AllSettled returns when every instance has either connected or
// failed at least once, so the application can report what is unavailable
// right at the start.
func ExamplePool_WaitFor() {
	p, err := pool.New(pool.Opts[Meta]{},
		pool.Instance[Meta]{Name: "a", Dialer: refusingDialer{addr: "10.0.1.1:3301"}},
		pool.Instance[Meta]{Name: "b", Dialer: refusingDialer{addr: "10.0.1.2:3301"}},
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = p.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.WaitFor(ctx, pool.AllSettled[Meta]); err != nil {
		fmt.Println(err)
		return
	}

	for st := range p.Instances() {
		fmt.Printf("%s: %s, error: %v\n", st.Name, st.Health, st.Err)
	}
	sum := p.Summary()
	fmt.Printf("total %d, ready %d, down %d\n", sum.Total, sum.Ready, sum.Down)

	// Output:
	// a: down, error: dial 10.0.1.1:3301: connection refused
	// b: down, error: dial 10.0.1.2:3301: connection refused
	// total 2, ready 0, down 2
}

// Subscribe receives availability changes, for example for metrics or logs.
// Each subscriber gets the events of every instance in order.
func ExamplePool_Subscribe() {
	p, err := pool.New(pool.Opts[Meta]{})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = p.Close() }()

	events := make(chan pool.Event[Meta], 8)
	cancel := p.Subscribe(func(ev pool.Event[Meta]) { events <- ev })
	defer cancel()

	if err := p.Add(pool.Instance[Meta]{
		Name:   "a",
		Dialer: refusingDialer{addr: "10.0.1.1:3301"},
		Meta:   Meta{DC: "dc1"},
	}); err != nil {
		fmt.Println(err)
		return
	}

	for range 2 {
		ev := <-events
		fmt.Printf("%s in %s: %s, health %s\n", ev.Name, ev.New.Meta.DC, ev.Kind, ev.New.Health)
	}

	// Output:
	// a in dc1: added, health connecting
	// a in dc1: down, health down
}

// Reconcile applies a new list of instances, for example from service
// discovery: new instances are added, missing ones are removed, and the
// existing ones are reconnected only if needReplace says so.
func ExamplePool_Reconcile() {
	instance := func(name, addr, dc string) pool.Instance[Meta] {
		return pool.Instance[Meta]{Name: name, Dialer: refusingDialer{addr: addr}, Meta: Meta{DC: dc}}
	}

	p, err := pool.New(pool.Opts[Meta]{},
		instance("a", "10.0.1.1:3301", "dc1"),
		instance("b", "10.0.1.2:3301", "dc1"),
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = p.Close() }()

	// Reconnect only if the address has changed; a new data center label
	// is applied without reconnecting.
	addressChanged := func(prev, next pool.Instance[Meta]) bool {
		return prev.Dialer.(refusingDialer).addr != next.Dialer.(refusingDialer).addr
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = p.Reconcile(ctx, []pool.Instance[Meta]{
		instance("a", "10.0.1.1:3301", "dc2"),
		instance("c", "10.0.1.3:3301", "dc1"),
	}, addressChanged)
	if err != nil {
		fmt.Println(err)
		return
	}

	for st := range p.Instances() {
		fmt.Println(st.Name, st.Meta.DC)
	}

	// Output:
	// a dc2
	// c dc1
}

// Plan returns the candidates for a route bound to one snapshot of the pool.
// A caller that owns retries, for example a vshard router, goes along the
// plan on errors that are safe to retry.
func ExamplePool_Plan() {
	p, err := pool.New(pool.Opts[Meta]{},
		pool.Instance[Meta]{Name: "a", Dialer: dialer("127.0.0.1:3301")},
		pool.Instance[Meta]{Name: "b", Dialer: dialer("127.0.0.1:3302")},
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = p.Close() }()

	plan, err := p.Plan(pool.Route{Mode: pool.ModePreferRO})
	if err != nil {
		fmt.Println(err)
		return
	}

	req := tarantool.NewCallRequest("box.info")
	for attempt := range plan {
		data, err := attempt.Doer.Do(req).Get()
		var clientErr tarantool.ClientError
		if errors.As(err, &clientErr) {
			// A network or timeout error: a read is safe to retry on the
			// next candidate.
			fmt.Println(attempt.Name, "failed, trying the next one:", err)
			continue
		}
		fmt.Println(attempt.Name, data, err)
		return
	}
	fmt.Println("no instance has answered")
}

// Doer binds a route to the pool, so any API that takes a tarantool.Doer
// works over the pool, for example the box package.
func ExamplePool_Doer() {
	p, err := pool.New(pool.Opts[Meta]{},
		pool.Instance[Meta]{Name: "a", Dialer: dialer("127.0.0.1:3301")})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = p.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.WaitReady(ctx, pool.ModeRW); err != nil {
		fmt.Println(err)
		return
	}

	b, err := box.New(p.Doer(pool.Route{Mode: pool.ModeRW}))
	if err != nil {
		fmt.Println(err)
		return
	}
	info, err := b.Info()
	fmt.Println(info.RO, err)
}

// NewWatcher subscribes to an event key on the instances of a mode. The pool
// moves the subscription when the master changes, so the callback always
// receives events of the current master.
func ExamplePool_NewWatcher() {
	p, err := pool.New(pool.Opts[Meta]{},
		pool.Instance[Meta]{Name: "a", Dialer: dialer("127.0.0.1:3301")},
		pool.Instance[Meta]{Name: "b", Dialer: dialer("127.0.0.1:3302")},
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = p.Close() }()

	watcher, err := p.NewWatcher("config.updated", func(ev tarantool.WatchEvent) {
		fmt.Println("from", ev.Conn.Addr(), "value", ev.Value)
	}, pool.ModeRW)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer watcher.Unregister()
}

// OnConnect checks a new connection before it receives requests, for
// example that the instance behind the address is the expected one. An
// error rejects the connection; the pool retries it later.
func ExampleOpts_onConnect() {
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

	p, err := pool.New(pool.Opts[Meta]{OnConnect: checkName},
		pool.Instance[Meta]{Name: "storage-a", Dialer: dialer("127.0.0.1:3301")})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = p.Close() }()
}

// IsReady serves a readiness probe: the service is ready while a master is
// available.
func ExamplePool_IsReady() {
	p, err := pool.New(pool.Opts[Meta]{},
		pool.Instance[Meta]{Name: "a", Dialer: dialer("127.0.0.1:3301")})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = p.Close() }()

	mux := http.NewServeMux()
	mux.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) {
		if !p.IsReady(pool.ModeRW) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
}

// Deactivate parks a pool: it stops serving requests, closes its connections
// gracefully and does not reconnect until Activate. A Switch does it for the
// pools of passive clusters.
func ExamplePool_Deactivate() {
	p, err := pool.New(pool.Opts[Meta]{},
		pool.Instance[Meta]{Name: "a", Dialer: refusingDialer{addr: "10.0.1.1:3301"}})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = p.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Deactivate(ctx); err != nil {
		fmt.Println(err)
		return
	}

	_, err = p.Do(tarantool.NewPingRequest(), pool.ModeAny).Get()
	fmt.Println(err)
	fmt.Println("parked:", p.Summary().Parked)

	// Output:
	// pool: deactivated
	// parked: 1
}

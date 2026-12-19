package pool_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool"
)

// A Switch sends requests to the active one of geo-replicated clusters and
// parks the pools of passive clusters.
func ExampleSwitch() {
	dc1, _ := pool.New(pool.Opts[Meta]{},
		pool.Instance[Meta]{Name: "dc1-a", Dialer: dialer("10.0.1.1:3301")})
	dc2, _ := pool.New(pool.Opts[Meta]{},
		pool.Instance[Meta]{Name: "dc2-a", Dialer: dialer("10.0.2.1:3301")})
	defer func() { _ = dc1.Close() }()
	defer func() { _ = dc2.Close() }()

	// A real application uses a source that follows the cluster
	// federation status.
	src := pool.NewManualSource("dc1")
	sw, err := pool.NewSwitch(map[string]*pool.Pool[Meta]{"dc1": dc1, "dc2": dc2}, src,
		pool.SwitchOpts[*pool.Pool[Meta]]{DrainTimeout: 5 * time.Second})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = sw.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = sw.Do(ctx, func(name string, p *pool.Pool[Meta]) error {
		_, err := p.Do(tarantool.NewPingRequest(), pool.ModeRW).Get()
		return err
	})
	fmt.Println(err)

	// The operator switches the traffic.
	src.Set("dc2")
}

// A GeoPool sends requests to the active cluster with the request methods
// of a pool, so the code that sends them does not see the switching.
func ExampleGeoPool() {
	dc1, _ := pool.New(pool.Opts[Meta]{},
		pool.Instance[Meta]{Name: "dc1-a", Dialer: dialer("10.0.1.1:3301")})
	dc2, _ := pool.New(pool.Opts[Meta]{},
		pool.Instance[Meta]{Name: "dc2-a", Dialer: dialer("10.0.2.1:3301")})
	defer func() { _ = dc1.Close() }()
	defer func() { _ = dc2.Close() }()

	src := pool.NewManualSource("dc1")
	geo, err := pool.NewGeoPool(map[string]*pool.Pool[Meta]{"dc1": dc1, "dc2": dc2}, src,
		pool.SwitchOpts[*pool.Pool[Meta]]{})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = geo.Close() }()

	// The same code works with a single pool.
	var r pool.Requester = geo
	_, err = r.Do(tarantool.NewPingRequest(), pool.ModeRW).Get() // dc1
	fmt.Println(err)

	// The operator switches the traffic; the next requests go to dc2.
	src.Set("dc2")
}

// waitActive waits until the switch reports the named target as active.
func waitActive[T any](sw *pool.Switch[T], name string) {
	for {
		if active, ok := sw.Active(); ok && active == name {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// A Switch works over any targets. Here they are names of clusters, which
// is enough to show how a ManualSource moves the traffic.
func ExampleManualSource() {
	src := pool.NewManualSource("dc1")
	sw, err := pool.NewSwitch(map[string]string{
		"dc1": "cluster in Moscow",
		"dc2": "cluster in Kazan",
	}, src, pool.SwitchOpts[string]{})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = sw.Close() }()

	call := func() {
		err := sw.Do(context.Background(), func(name, cluster string) error {
			fmt.Println(name, "->", cluster)
			return nil
		})
		if err != nil {
			fmt.Println(err)
		}
	}

	waitActive(sw, "dc1")
	call()

	src.Set("dc2")
	waitActive(sw, "dc2")
	call()

	// Nothing is active, for example while a federation is switching.
	src.Set("")
	for {
		if _, ok := sw.Active(); !ok {
			break
		}
		time.Sleep(time.Millisecond)
	}
	call()

	// Output:
	// dc1 -> cluster in Moscow
	// dc2 -> cluster in Kazan
	// pool: no active cluster
}

// statusSource is an ActiveSource that polls a status function, like a
// source that asks every cluster whether it is active.
type statusSource struct {
	status  func() string
	recheck chan struct{}
	checks  atomic.Int32
}

func newStatusSource(status func() string) *statusSource {
	return &statusSource{status: status, recheck: make(chan struct{}, 1)}
}

func (s *statusSource) Watch(ctx context.Context, update func(string, bool)) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		s.checks.Add(1)
		active := s.status()
		update(active, active != "")

		select {
		case <-ticker.C:
		case <-s.recheck:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (s *statusSource) Recheck() {
	select {
	case s.recheck <- struct{}{}:
	default:
	}
}

// IsSwitchSignal makes the switch recheck the status at once when a call
// fails because the cluster has become passive, without waiting for the next
// poll.
func (s *statusSource) IsSwitchSignal(err error) bool {
	return err != nil && strings.Contains(err.Error(), "cluster is passive")
}

// A custom ActiveSource follows an external status, and SwitchSignaler lets
// errors of calls trigger an immediate recheck.
func ExampleActiveSource() {
	var active atomic.Value
	active.Store("dc1")
	src := newStatusSource(func() string { return active.Load().(string) })

	sw, err := pool.NewSwitch(map[string]string{"dc1": "dc1", "dc2": "dc2"}, src,
		pool.SwitchOpts[string]{})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = sw.Close() }()
	waitActive(sw, "dc1")

	// The federation moves the active cluster; the first call to the old
	// one fails and triggers a recheck instead of waiting for the poll.
	active.Store("dc2")
	err = sw.Do(context.Background(), func(name, _ string) error {
		return errors.New("DML is blocked, cluster is passive")
	})
	fmt.Println(err)

	waitActive(sw, "dc2")
	fmt.Println("rechecked before the poll:", src.checks.Load() == 2)

	// Output:
	// DML is blocked, cluster is passive
	// rechecked before the poll: true
}

// Acquire is for asynchronous work: the target stays usable, and is not
// parked, until release is called, so release it after the future is done.
func ExampleSwitch_Acquire() {
	dc1, _ := pool.New(pool.Opts[Meta]{},
		pool.Instance[Meta]{Name: "dc1-a", Dialer: dialer("10.0.1.1:3301")})
	defer func() { _ = dc1.Close() }()

	sw, err := pool.NewSwitch(map[string]*pool.Pool[Meta]{"dc1": dc1},
		pool.NewManualSource("dc1"), pool.SwitchOpts[*pool.Pool[Meta]]{WaitForActive: true})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = sw.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, p, release, err := sw.Acquire(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}

	fut := p.Do(tarantool.NewPingRequest(), pool.ModeRW)
	go func() {
		defer release()
		_, err := fut.Get()
		fmt.Println(err)
	}()
}

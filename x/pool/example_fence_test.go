package pool_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

// Fencing bypasses an instance that is connected but rejects requests, for
// example a replica that has lost its coordinator and considers itself
// passive while its cluster is active. The pool learns it from the error of
// a request and sends the next requests to other instances, without a
// reconnection.
func ExampleFenceOpts() {
	master, replica := pooltest.NewInstance("master"), pooltest.NewInstance("replica")
	master.SetResult("master")
	replica.SetResult("replica")
	replica.SetReadOnly(true)

	p, _ := pool.New(pool.Opts[Meta]{Fence: pool.FenceOpts{
		IsFenced: func(err error) bool {
			var se tarantool.ServerError
			return errors.As(err, &se) && strings.Contains(se.Msg, "is passive")
		},
		// The instance stays fenced for 1s, 2s, 4s and so on while it keeps
		// rejecting requests.
		Backoff: pool.ExponentialBackoff{Min: time.Second, Max: time.Minute},
	}},
		pool.Instance[Meta]{Name: master.Name(), Dialer: master.Dialer()},
		pool.Instance[Meta]{Name: replica.Name(), Dialer: replica.Dialer()})
	defer func() { _ = p.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = p.WaitFor(ctx, pool.AllReady[Meta])

	call := func() string {
		var res []string
		if err := p.Do(tarantool.NewCallRequest("whoami"), pool.ModePreferRO).
			GetTyped(&res); err != nil {
			return "error: " + err.Error()
		}
		return res[0]
	}
	fmt.Println(call())

	replica.SetError(iproto.ER_PROC_LUA, "the instance is passive")
	fmt.Println(call())
	// The replica is fenced: reads fall back to the master.
	fmt.Println(call())

	st, _ := p.Instance("replica")
	fmt.Println("fenced:", st.Fenced, "health:", st.Health)

	// Output:
	// replica
	// error: the instance is passive (0x20)
	// master
	// fenced: true health: ready
}

// A probe checks a fenced instance when its fence expires and a new
// connection before it gets requests, so requests do not reach an instance
// that rejects them. A FailoverSource relies on it to try the clusters again
// without sending requests to a passive one.
func ExampleFenceOpts_probe() {
	isPassive := func(err error) bool {
		var se tarantool.ServerError
		return errors.As(err, &se) && strings.Contains(se.Msg, "is passive")
	}
	opts := pool.Opts[Meta]{Fence: pool.FenceOpts{
		IsFenced: isPassive,
		// The application decides which request checks the instance; it
		// must fail with the same error as the requests do.
		Probe: func(ctx context.Context, conn *tarantool.Connection) error {
			_, err := conn.Do(tarantool.NewCallRequest("app.check_serving").Context(ctx)).Get()
			return err
		},
	}}

	inst := pooltest.NewInstance("a")
	inst.SetError(iproto.ER_PROC_LUA, "the instance is passive")
	p, _ := pool.New(opts, pool.Instance[Meta]{Name: inst.Name(), Dialer: inst.Dialer()})
	defer func() { _ = p.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = p.WaitFor(ctx, pool.AllReady[Meta])

	// The instance is fenced as soon as it connects.
	st, _ := p.Instance("a")
	fmt.Println("fenced:", st.Fenced)
	_, err := p.Do(tarantool.NewCallRequest("whoami"), pool.ModeAny).Get()
	fmt.Println(errors.Is(err, pool.ErrNoInstance))

	// Output:
	// fenced: true
	// true
}

package pooltest_test

import (
	"context"
	"fmt"
	"time"

	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

// Fake instances let a test check the routing of a pool and its reaction to
// a failover without Tarantool.
func Example() {
	a := pooltest.NewInstance("a")
	b := pooltest.NewInstance("b")
	b.SetReadOnly(true)

	p, err := pool.New(pool.Opts[struct{}]{},
		pool.Instance[struct{}]{Name: "a", Dialer: a.Dialer()},
		pool.Instance[struct{}]{Name: "b", Dialer: b.Dialer()},
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = p.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.WaitFor(ctx, pool.AllReady[struct{}]); err != nil {
		fmt.Println(err)
		return
	}

	_, _ = p.Do(tarantool.NewCallRequest("write"), pool.ModeRW).Get()
	fmt.Println("served by a:", a.Served(iproto.IPROTO_CALL), "by b:", b.Served(iproto.IPROTO_CALL))

	// Failover: b becomes the master.
	a.SetReadOnly(true)
	b.SetReadOnly(false)
	for {
		if st, _ := p.Instance("b"); st.Role == pool.RoleMaster {
			break
		}
		time.Sleep(time.Millisecond)
	}

	_, _ = p.Do(tarantool.NewCallRequest("write"), pool.ModeRW).Get()
	fmt.Println("served by a:", a.Served(iproto.IPROTO_CALL), "by b:", b.Served(iproto.IPROTO_CALL))

	// Output:
	// served by a: 1 by b: 0
	// served by a: 1 by b: 1
}

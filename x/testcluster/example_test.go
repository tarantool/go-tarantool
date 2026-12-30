package testcluster_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/testcluster"
)

// A test of a client that has to survive a failure of the leader.
func ExampleRun() {
	var t *testing.T // It is the argument of a real test.

	c := testcluster.Run(t, testcluster.Spec{
		App:  testcluster.Dir("testdata/app"),
		Init: "init.lua",
		Replicasets: []testcluster.Replicaset{{
			Name:      "r1",
			Instances: []testcluster.InstanceSpec{{Name: "a"}, {Name: "b"}, {Name: "c"}},
			Leader:    "a",
		}},
		Ready: []testcluster.Condition{testcluster.LeaderIs("r1", "a")},
	})

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	// Pass c.Dialers() to the tested client here.

	if err := c.Instance("a").Kill(); err != nil {
		t.Fatal(err)
	}

	// Check here that the client still reads from "b" and "c".

	if err := c.Instance("a").Restart(ctx); err != nil {
		t.Fatal(err)
	}
	// Without conditions it waits until the replication is restored.
	if err := c.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}

// One cluster can be shared between all the tests of a package: create it in
// TestMain. Close it with KeepIf(code != 0), where the code is a result of
// m.Run.
func ExampleNew() {
	c, err := testcluster.New(testcluster.Spec{
		Name: "example",
		App:  testcluster.Dir("testdata/app"),
		Init: "init.lua",
		Replicasets: []testcluster.Replicaset{{
			Name:      "r1",
			Instances: []testcluster.InstanceSpec{{Name: "a"}},
		}},
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = c.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	if err := c.Start(ctx); err != nil {
		fmt.Println(err)
		return
	}

	conn, err := tarantool.Connect(ctx, c.Instance("a").Dialer(), tarantool.Opts{})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = conn.Close() }()

	res, err := conn.Do(tarantool.NewCallRequest("api.put").
		Args([]any{1, "one"}).
		Context(ctx),
	).Get()
	fmt.Println(res, err)

	name, err := c.Identify(ctx, conn)
	fmt.Println(name, err)

	// Output:
	// [[1 one]] <nil>
	// a <nil>
}

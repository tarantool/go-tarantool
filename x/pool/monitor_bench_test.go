package pool

import (
	"context"
	"testing"
	"time"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

// cmBenchCases are the variants of the request path: without an observer
// and with the observer of Opts.Fence.
var cmBenchCases = []struct {
	name    string
	observe bool
}{
	{"plain", false},
	{"observed", true},
}

// cmBenchEndpoint returns an endpoint of the connection, with an observer
// that does nothing if observe is set.
func cmBenchEndpoint(conn *tarantool.Connection, observe bool) *endpoint[zone] {
	e := &endpoint[zone]{}
	if observe {
		e.observer.Store(&resultObserver{conn: conn, fn: func(error) {}})
	}
	return e
}

// BenchmarkObservedWrap measures what the pool adds to a request sent to a
// connection and read, without routing and the network: the connection is
// closed, so the future fails at once. The observer does nothing, so the
// difference between the variants is the cost of observing itself: the
// wrapper of the future, of the doer for a plan, and the call.
func BenchmarkObservedWrap(b *testing.B) {
	conn := closedConn(b)
	req := tarantool.NewPingRequest()
	p := &Pool[zone]{}
	for _, bc := range cmBenchCases {
		e := cmBenchEndpoint(conn, bc.observe)
		b.Run("do/"+bc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := p.do(e, conn, req).Get(); err == nil {
					b.Fatal("a request to a closed connection has succeeded")
				}
			}
		})
		b.Run("doer/"+bc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := p.doer(e, conn).Do(req).Get(); err == nil {
					b.Fatal("a request to a closed connection has succeeded")
				}
			}
		})
	}
}

// cmBenchPool creates a pool of two ready fake instances, with Opts.Fence
// if observe is set.
func cmBenchPool(b *testing.B, observe bool) *Pool[zone] {
	b.Helper()
	var opts Opts[zone]
	if observe {
		opts.Fence = FenceOpts{IsFenced: cmIsPassive}
	}
	var insts []Instance[zone]
	for _, name := range []string{"a", "b"} {
		srv := pooltest.NewInstance(name)
		srv.SetReadOnly(true)
		insts = append(insts, Instance[zone]{Name: name, Dialer: srv.Dialer()})
	}
	p, err := New(opts, insts...)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = p.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := p.WaitFor(ctx, AllReady[zone]); err != nil {
		b.Fatal(err)
	}
	return p
}

// BenchmarkObservedDo measures a ping by Pool.Do to a fake instance in
// memory: routing, the round trip through the connection and the read of
// the result, without and with the observer of Opts.Fence.
func BenchmarkObservedDo(b *testing.B) {
	for _, bc := range cmBenchCases {
		b.Run(bc.name, func(b *testing.B) {
			p := cmBenchPool(b, bc.observe)
			req := tarantool.NewPingRequest()
			b.ReportAllocs()
			for b.Loop() {
				if _, err := p.Do(req, ModeRO).Get(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkObservedPlan measures a ping by the Doer of the first attempt of
// Pool.Plan, as a caller that owns retries sends it, without and with the
// observer of Opts.Fence.
func BenchmarkObservedPlan(b *testing.B) {
	for _, bc := range cmBenchCases {
		b.Run(bc.name, func(b *testing.B) {
			p := cmBenchPool(b, bc.observe)
			req := tarantool.NewPingRequest()
			b.ReportAllocs()
			for b.Loop() {
				plan, err := p.Plan(Route{Mode: ModeRO})
				if err != nil {
					b.Fatal(err)
				}
				var fut tarantool.Future
				for a := range plan {
					fut = a.Doer.Do(req)
					break
				}
				if fut == nil {
					b.Fatal("an empty plan")
				}
				if _, err := fut.Get(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

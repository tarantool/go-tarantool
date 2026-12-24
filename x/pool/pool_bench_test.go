package pool

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tarantool/go-tarantool/v3"
)

func benchStates(n int) []InstanceState[zone] {
	states := make([]InstanceState[zone], 0, n)
	for i := range n {
		role := RoleReplica
		if i == 0 {
			role = RoleMaster
		}
		dc := "dc1"
		if i%2 == 1 {
			dc = "dc2"
		}
		states = append(states, readyState(fmt.Sprintf("i%03d", i), role, dc))
	}
	return states
}

func byDC(s InstanceState[zone]) int {
	if s.Meta.DC == "dc1" {
		return 1
	}
	return 0
}

// BenchmarkPlan measures selection of the first candidate, the hot path of
// every request.
func BenchmarkPlan(b *testing.B) {
	for _, n := range []int{3, 30} {
		for _, bal := range []struct {
			name string
			b    Balancer[zone]
		}{
			{"round_robin", RoundRobin[zone]()},
			{"priority", Priority(byDC)},
		} {
			p := bal.b.Build(Snapshot[zone]{Instances: benchStates(n)})
			for _, mode := range []Mode{ModeRW, ModePreferRO} {
				name := fmt.Sprintf("%s/n=%d/%s", bal.name, n, mode)
				b.Run(name, func(b *testing.B) {
					info := PickInfo{Route: Route{Mode: mode}}
					b.ReportAllocs()
					for b.Loop() {
						for c := range p.Plan(info) {
							_ = c
							break
						}
					}
				})
			}
		}
	}
}

// BenchmarkFirst measures the fast path of the built-in balancers.
func BenchmarkFirst(b *testing.B) {
	for _, n := range []int{3, 30} {
		p := Priority(byDC).Build(Snapshot[zone]{Instances: benchStates(n)})
		fp := p.(FirstPicker)
		for _, mode := range []Mode{ModeRW, ModePreferRO} {
			b.Run(fmt.Sprintf("n=%d/%s", n, mode), func(b *testing.B) {
				info := PickInfo{Route: Route{Mode: mode}}
				b.ReportAllocs()
				for b.Loop() {
					if _, ok := fp.First(info); !ok {
						b.Fatal("no candidate")
					}
				}
			})
		}
	}
}

// benchView builds a view of ready instances over connections that are
// never used for sending.
func benchView(states []InstanceState[zone], bal Balancer[zone]) *view[zone] {
	n := len(states)
	lay := &layout[zone]{index: make(map[string]int, n)}
	v := &view[zone]{lay: lay, states: states, conns: make([]*tarantool.Connection, n)}
	for i, st := range states {
		e := &endpoint[zone]{st: st}
		lay.ends = append(lay.ends, e)
		lay.index[st.Name] = i
		conn := &tarantool.Connection{}
		v.conns[i] = conn
		v.ready = append(v.ready, conn)
		v.readyEnds = append(v.readyEnds, e)
	}
	v.picker = bal.Build(Snapshot[zone]{Instances: states})
	v.first, _ = v.picker.(FirstPicker)
	v.levels, _ = v.picker.(*levelPicker)
	return v
}

// BenchmarkViewPick measures routing in Pool.DoRoute without sending.
func BenchmarkViewPick(b *testing.B) {
	for _, n := range []int{3, 30} {
		v := benchView(benchStates(n), RoundRobin[zone]())
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, _, err := v.pick(Route{Mode: ModeRO}, nil); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

// BenchmarkViewPickFallback measures routing when every connection but the
// last one in the plan is closed, so the whole plan is walked.
func BenchmarkViewPickFallback(b *testing.B) {
	closed := closedConn(b)
	for _, n := range []int{3, 30} {
		v := benchView(benchStates(n), RoundRobin[zone]())
		for i := range v.ready {
			if i != 0 {
				v.ready[i] = closed
			}
		}
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				// The master is the only live connection: prefer_ro walks
				// all replicas first.
				if _, _, err := v.pick(Route{Mode: ModePreferRO}, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkPoolPlan measures Pool.Plan with a caller that takes the first
// attempt.
func BenchmarkPoolPlan(b *testing.B) {
	p := &Pool[zone]{}
	p.view.Store(benchView(benchStates(3), RoundRobin[zone]()))
	b.ReportAllocs()
	for b.Loop() {
		plan, err := p.Plan(Route{Mode: ModeRO})
		if err != nil {
			b.Fatal(err)
		}
		for a := range plan {
			_ = a
			break
		}
	}
}

// BenchmarkPublish measures building a snapshot: it happens on every state
// change, including every periodic role check of every instance.
func BenchmarkPublish(b *testing.B) {
	for _, n := range []int{3, 30, 300} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			p := benchPool(b, n)
			b.ReportAllocs()
			for b.Loop() {
				p.mu.Lock()
				p.publishLocked()
				p.mu.Unlock()
			}
		})
	}
}

// BenchmarkSummary measures reading the aggregated state.
func BenchmarkSummary(b *testing.B) {
	for _, n := range []int{3, 30} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			p := benchPool(b, n)
			b.ReportAllocs()
			for b.Loop() {
				_ = p.Summary()
			}
		})
	}
}

// benchPool creates a pool whose instances stay in HealthConnecting.
func benchPool(b *testing.B, n int) *Pool[zone] {
	b.Helper()
	d := newGateDialer()
	insts := make([]Instance[zone], 0, n)
	for i := range n {
		insts = append(insts, Instance[zone]{Name: fmt.Sprintf("i%03d", i), Dialer: d})
	}
	p, err := New(Opts[zone]{}, insts...)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = p.Close() })
	return p
}

// silentBenchPool creates a pool of n ready instances over silent
// connections: the first one is a master, the rest are replicas.
func silentBenchPool(b *testing.B, n int) (*Pool[zone], *scriptedDetector, []string) {
	b.Helper()
	roles := map[string]Role{}
	names := make([]string, 0, n)
	insts := make([]Instance[zone], 0, n)
	for i := range n {
		name := fmt.Sprintf("i%03d", i)
		names = append(names, name)
		roles[name] = RoleReplica
		if i == 0 {
			roles[name] = RoleMaster
		}
		insts = append(insts, silentInstance(name))
	}
	d := newScriptedDetector(roles)
	p, err := New(Opts[zone]{Detector: d, CheckInterval: time.Hour}, insts...)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = p.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := p.WaitFor(ctx, AllReady[zone]); err != nil {
		b.Fatal(err)
	}
	return p, d, names
}

// BenchmarkPickDuringChurn measures routing while another goroutine changes
// roles of replicas, so a new snapshot is published all the time.
func BenchmarkPickDuringChurn(b *testing.B) {
	for _, n := range []int{30, 300} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			p, d, names := silentBenchPool(b, n)

			stop := make(chan struct{})
			var churned atomic.Int64
			go func() {
				role := RoleMaster
				for i := 1; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					// Flip a replica, keep the master.
					d.tryPush(names[1+i%(len(names)-1)], role)
					if role == RoleMaster {
						role = RoleReplica
					} else {
						role = RoleMaster
					}
					churned.Add(1)
				}
			}()
			defer close(stop)

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, _, err := p.view.Load().pick(Route{Mode: ModeRO}, nil); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
			b.ReportMetric(float64(churned.Load())/b.Elapsed().Seconds(), "publishes/s")
		})
	}
}

// BenchmarkSummaryLarge measures reading the state of a large ready pool.
func BenchmarkSummaryLarge(b *testing.B) {
	p, _, _ := silentBenchPool(b, 300)
	b.ReportAllocs()
	for b.Loop() {
		_ = p.Summary()
	}
}

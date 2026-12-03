package pool_test

import (
	"cmp"
	"fmt"
	"iter"
	"slices"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool"
)

// Priority sends requests to the local data center and falls back to the
// other one only when no local instance is ready.
func ExamplePriority() {
	local := pool.Priority(func(st pool.InstanceState[Meta]) int {
		if st.Meta.DC == "dc1" {
			return 1
		}
		return 0
	})

	p, err := pool.New(pool.Opts[Meta]{Balancer: local},
		pool.Instance[Meta]{Name: "a", Dialer: dialer("10.0.1.1:3301"), Meta: Meta{DC: "dc1"}},
		pool.Instance[Meta]{Name: "b", Dialer: dialer("10.0.2.1:3301"), Meta: Meta{DC: "dc2"}},
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = p.Close() }()

	_, err = p.Do(tarantool.NewPingRequest(), pool.ModePreferRO).Get()
	fmt.Println(err)
}

// A balancer can be tried without a pool: build a picker for a snapshot and
// look at its plans. Priority keeps the local data center first and rotates
// the instances inside it.
func ExamplePriority_plan() {
	local := pool.Priority(func(st pool.InstanceState[Meta]) int {
		if st.Meta.DC == "dc1" {
			return 1
		}
		return 0
	})

	picker := local.Build(pool.Snapshot[Meta]{Instances: []pool.InstanceState[Meta]{
		{Name: "a", Role: pool.RoleReplica, Health: pool.HealthReady, Meta: Meta{DC: "dc1"}},
		{Name: "b", Role: pool.RoleReplica, Health: pool.HealthReady, Meta: Meta{DC: "dc1"}},
		{Name: "c", Role: pool.RoleReplica, Health: pool.HealthReady, Meta: Meta{DC: "dc2"}},
		{Name: "m", Role: pool.RoleMaster, Health: pool.HealthReady, Meta: Meta{DC: "dc2"}},
	}})

	for range 2 {
		var names []string
		for c := range picker.Plan(pool.PickInfo{Route: pool.Route{Mode: pool.ModePreferRO}}) {
			names = append(names, c.Name)
		}
		fmt.Println(names)
	}

	// Output:
	// [a b c m]
	// [b a c m]
}

// WeightedMeta is metadata with an instance weight.
type WeightedMeta struct {
	Weight int
}

// heaviestFirst is a custom balancer: it always prefers the instances with
// the largest weight and does not rotate them.
type heaviestFirst struct{}

func (heaviestFirst) Build(s pool.Snapshot[WeightedMeta]) pool.Picker {
	states := slices.Clone(s.Instances)
	slices.SortStableFunc(states, func(a, b pool.InstanceState[WeightedMeta]) int {
		return cmp.Compare(b.Meta.Weight, a.Meta.Weight)
	})
	return orderedPicker{states: states}
}

// orderedPicker yields the instances of a mode in a fixed order. A Picker
// is immutable: everything it needs is computed in Build.
type orderedPicker struct {
	states []pool.InstanceState[WeightedMeta]
}

func (p orderedPicker) Plan(info pool.PickInfo) iter.Seq[pool.Candidate] {
	return func(yield func(pool.Candidate) bool) {
		for _, st := range p.states {
			if info.Route.Mode == pool.ModeRW && st.Role != pool.RoleMaster {
				continue
			}
			if info.Route.Mode == pool.ModeRO && st.Role != pool.RoleReplica {
				continue
			}
			if !yield(pool.Candidate{Name: st.Name}) {
				return
			}
		}
	}
}

// A custom balancer implements Build and returns a Picker. Pass it in
// Opts.Balancer to use it in a pool.
func ExampleBalancer() {
	var b pool.Balancer[WeightedMeta] = heaviestFirst{}

	picker := b.Build(pool.Snapshot[WeightedMeta]{Instances: []pool.InstanceState[WeightedMeta]{
		{Name: "small", Role: pool.RoleReplica, Meta: WeightedMeta{Weight: 1}},
		{Name: "large", Role: pool.RoleReplica, Meta: WeightedMeta{Weight: 10}},
		{Name: "master", Role: pool.RoleMaster, Meta: WeightedMeta{Weight: 5}},
	}})

	for _, mode := range []pool.Mode{pool.ModeAny, pool.ModeRO, pool.ModeRW} {
		var names []string
		for c := range picker.Plan(pool.PickInfo{Route: pool.Route{Mode: mode}}) {
			names = append(names, c.Name)
		}
		fmt.Println(mode, names)
	}

	// Output:
	// any [large master small]
	// ro [large small]
	// rw [master]
}

// Policy is a route hint for hintPicker.
type Policy struct {
	// Nearest sends a request to the first instance instead of the last.
	Nearest bool
}

type hintBalancer struct{}

func (hintBalancer) Build(s pool.Snapshot[Meta]) pool.Picker {
	return hintPicker{states: s.Instances}
}

// hintPicker reads Route.Hint: a custom balancer can take per-request
// policies that the built-in modes do not have, for example the nearest and
// balanced modes of vshard.
type hintPicker struct {
	states []pool.InstanceState[Meta]
}

func (p hintPicker) Plan(info pool.PickInfo) iter.Seq[pool.Candidate] {
	return func(yield func(pool.Candidate) bool) {
		policy, _ := info.Route.Hint.(Policy)
		order := slices.Clone(p.states)
		if !policy.Nearest {
			slices.Reverse(order)
		}
		for _, st := range order {
			if !yield(pool.Candidate{Name: st.Name}) {
				return
			}
		}
	}
}

// Route.Hint passes a per-request policy to a custom balancer.
func ExampleRoute_hint() {
	picker := hintBalancer{}.Build(pool.Snapshot[Meta]{Instances: []pool.InstanceState[Meta]{
		{Name: "near"}, {Name: "far"},
	}})

	for _, route := range []pool.Route{
		{Mode: pool.ModeAny, Hint: Policy{Nearest: true}},
		{Mode: pool.ModeAny},
	} {
		for c := range picker.Plan(pool.PickInfo{Route: route}) {
			fmt.Println(c.Name)
			break
		}
	}

	// Output:
	// near
	// far
}

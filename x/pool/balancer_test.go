package pool

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func readyState(name string, role Role, dc string) InstanceState[zone] {
	return InstanceState[zone]{Name: name, Role: role, Health: HealthReady, Meta: zone{DC: dc}}
}

func plan(p Picker, mode Mode) []string {
	var names []string
	for c := range p.Plan(PickInfo{Route: Route{Mode: mode}}) {
		names = append(names, c.Name)
	}
	return names
}

func first(p Picker) string {
	for c := range p.Plan(PickInfo{Route: Route{Mode: ModeRO}}) {
		return c.Name
	}
	return ""
}

func TestRoundRobin_Modes(t *testing.T) {
	snap := Snapshot[zone]{Instances: []InstanceState[zone]{
		readyState("m1", RoleMaster, ""),
		readyState("r1", RoleReplica, ""),
		readyState("r2", RoleReplica, ""),
	}}
	p := RoundRobin[zone]().Build(snap)

	assert.ElementsMatch(t, []string{"m1"}, plan(p, ModeRW))
	assert.ElementsMatch(t, []string{"r1", "r2"}, plan(p, ModeRO))
	assert.ElementsMatch(t, []string{"m1", "r1", "r2"}, plan(p, ModeAny))

	preferRO := plan(p, ModePreferRO)
	require.Len(t, preferRO, 3)
	assert.ElementsMatch(t, []string{"r1", "r2"}, preferRO[:2], "replicas go first")
	assert.Equal(t, "m1", preferRO[2], "the master is the fallback")

	preferRW := plan(p, ModePreferRW)
	require.Len(t, preferRW, 3)
	assert.Equal(t, "m1", preferRW[0], "the master goes first")
}

func TestRoundRobin_Rotates(t *testing.T) {
	b := RoundRobin[zone]()
	snap := Snapshot[zone]{Instances: []InstanceState[zone]{
		readyState("r1", RoleReplica, ""),
		readyState("r2", RoleReplica, ""),
		readyState("r3", RoleReplica, ""),
	}}

	p := b.Build(snap)
	seen := map[string]int{}
	for range 6 {
		seen[first(p)]++
	}
	assert.Equal(t, map[string]int{"r1": 2, "r2": 2, "r3": 2}, seen)

	// The rotation continues on a new snapshot of the same balancer.
	p2 := b.Build(snap)
	assert.NotEqual(t, first(p), first(p2))
}

func TestRoundRobin_EmptyMode(t *testing.T) {
	p := RoundRobin[zone]().Build(Snapshot[zone]{Instances: []InstanceState[zone]{
		readyState("r1", RoleReplica, ""),
	}})
	assert.Empty(t, plan(p, ModeRW))
	assert.Equal(t, []string{"r1"}, plan(p, ModePreferRW), "falls back to replicas")
}

func TestPriority_LocalDCFirst(t *testing.T) {
	b := Priority(func(s InstanceState[zone]) int {
		if s.Meta.DC == "dc1" {
			return 1
		}
		return 0
	})

	p := b.Build(Snapshot[zone]{Instances: []InstanceState[zone]{
		readyState("a", RoleReplica, "dc2"),
		readyState("b", RoleReplica, "dc1"),
		readyState("c", RoleReplica, "dc1"),
		readyState("d", RoleReplica, "dc2"),
	}})

	for range 4 {
		got := first(p)
		assert.Contains(t, []string{"b", "c"}, got, "the local DC serves all requests")
	}
	full := plan(p, ModeRO)
	require.Len(t, full, 4)
	assert.ElementsMatch(t, []string{"b", "c"}, full[:2])
	assert.ElementsMatch(t, []string{"a", "d"}, full[2:])

	// Without the local DC the other one is used.
	p = b.Build(Snapshot[zone]{Instances: []InstanceState[zone]{
		readyState("a", RoleReplica, "dc2"),
		readyState("d", RoleReplica, "dc2"),
	}})
	assert.Contains(t, []string{"a", "d"}, first(p))
}

func TestPlan_StopsEarly(t *testing.T) {
	p := RoundRobin[zone]().Build(Snapshot[zone]{Instances: []InstanceState[zone]{
		readyState("m1", RoleMaster, ""),
		readyState("r1", RoleReplica, ""),
	}})
	n := 0
	for range p.Plan(PickInfo{Route: Route{Mode: ModePreferRO}}) {
		n++
		break
	}
	assert.Equal(t, 1, n)
}

// Instances of a priority level rotate from plan to plan whatever the number
// of levels is.
func TestPriority_RotatesInsideLevel(t *testing.T) {
	p := Priority(func(s InstanceState[zone]) int {
		if s.Meta.DC == "dc1" {
			return 1
		}
		return 0
	}).Build(Snapshot[zone]{Instances: []InstanceState[zone]{
		readyState("a", RoleReplica, "dc1"),
		readyState("b", RoleReplica, "dc1"),
		readyState("c", RoleReplica, "dc2"),
		readyState("d", RoleReplica, "dc2"),
	}})

	seen := map[string]int{}
	for range 4 {
		seen[plan(p, ModeRO)[0]]++
	}
	assert.Equal(t, map[string]int{"a": 2, "b": 2}, seen)
}

// The built-in balancers route without allocations, including the walk
// over the whole plan when the first candidates are closed.
func TestViewPick_DoesNotAllocate(t *testing.T) {
	v := benchView(benchStates(3), RoundRobin[zone]())
	closed := closedConn(t)
	assert.Zero(t, testing.AllocsPerRun(100, func() {
		_, _, _ = v.pick(Route{Mode: ModeRO}, nil)
	}), "the fast path")

	for i := range v.ready {
		if i != 0 {
			v.ready[i] = closed
		}
	}
	conn, _, err := v.pick(Route{Mode: ModePreferRO}, nil)
	require.NoError(t, err)
	assert.Same(t, v.ready[0], conn, "the master is the only live connection")
	assert.Zero(t, testing.AllocsPerRun(100, func() {
		_, _, _ = v.pick(Route{Mode: ModePreferRO}, nil)
	}), "the walk over the plan")
}

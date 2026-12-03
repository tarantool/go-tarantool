package pool

import (
	"iter"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func states(hs ...InstanceState[zone]) []InstanceState[zone] {
	return hs
}

func TestConditions(t *testing.T) {
	ready := InstanceState[zone]{Name: "a", Health: HealthReady, Role: RoleReplica}
	master := InstanceState[zone]{Name: "m", Health: HealthReady, Role: RoleMaster}
	down := InstanceState[zone]{Name: "b", Health: HealthDown}
	connecting := InstanceState[zone]{Name: "c", Health: HealthConnecting}
	parked := InstanceState[zone]{Name: "p", Health: HealthParked}

	tests := []struct {
		name string
		cond func([]InstanceState[zone]) bool
		in   []InstanceState[zone]
		want bool
	}{
		{"settled: down and ready", wrap(AllSettled[zone]), states(ready, down), true},
		{"settled: parked", wrap(AllSettled[zone]), states(parked), true},
		{"settled: connecting", wrap(AllSettled[zone]), states(ready, connecting), false},
		{"settled: empty", wrap(AllSettled[zone]), states(), true},
		{"all ready", wrap(AllReady[zone]), states(ready, master), true},
		{"all ready: down", wrap(AllReady[zone]), states(ready, down), false},
		{"all ready: empty", wrap(AllReady[zone]), states(), false},
		{"has master", wrap(HasMaster[zone]), states(ready, master), true},
		{"has master: none", wrap(HasMaster[zone]), states(ready, down), false},
		{"quorum 2 of 2", wrap(Quorum[zone](2)), states(ready, master, down), true},
		{"quorum 2 of 1", wrap(Quorum[zone](2)), states(ready, down), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.cond(tc.in))
		})
	}
}

func wrap(cond func(iter.Seq[InstanceState[zone]]) bool) func([]InstanceState[zone]) bool {
	return func(in []InstanceState[zone]) bool {
		return cond(slices.Values(in))
	}
}

func TestExponentialBackoff(t *testing.T) {
	b := ExponentialBackoff{Min: 100 * time.Millisecond, Max: time.Second}
	assert.Equal(t, 100*time.Millisecond, b.Next(0))
	assert.Equal(t, 100*time.Millisecond, b.Next(1))
	assert.Equal(t, 200*time.Millisecond, b.Next(2))
	assert.Equal(t, 800*time.Millisecond, b.Next(4))
	assert.Equal(t, time.Second, b.Next(5))
	assert.Equal(t, time.Second, b.Next(100))
}

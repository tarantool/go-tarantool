package pool

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
)

// With MultiMasterReject every way to use a write route is
// rejected while there are two masters.
func TestPool_MultiMasterRejectCoversWriteRoutes(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster, "b": RoleMaster})
	p := newSilentPool(t, d, Opts[zone]{MultipleMasters: MultiMasterReject}, "a", "b")

	for _, mode := range []Mode{ModeRW, ModePreferRW} {
		t.Run(mode.String(), func(t *testing.T) {
			r := Route{Mode: mode}
			_, err := p.DoRoute(tarantool.NewPingRequest(), r).Get()
			require.ErrorIs(t, err, ErrMultipleMasters)
			_, err = p.NewStream(r)
			require.ErrorIs(t, err, ErrMultipleMasters)
			_, err = p.NewPrepared("SELECT 1", r)
			require.ErrorIs(t, err, ErrMultipleMasters)
			_, err = p.Plan(r)
			require.ErrorIs(t, err, ErrMultipleMasters)
			assert.False(t, p.IsReady(mode))

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			require.ErrorIs(t, p.WaitReady(ctx, mode), context.DeadlineExceeded)
		})
	}

	// Routes without writes are not affected.
	assert.True(t, p.IsReady(ModeAny))
	_, err := p.NewStream(Route{Mode: ModeAny})
	require.NoError(t, err)
	plan, err := p.Plan(Route{Mode: ModeAny})
	require.NoError(t, err)
	n := 0
	for range plan {
		n++
	}
	assert.Equal(t, 2, n)
}

// Plan is bound to one snapshot and yields connections in the
// balancer order.
func TestPool_PlanFollowsBalancerOrder(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"m": RoleMaster, "r": RoleReplica})
	p := newSilentPool(t, d, Opts[zone]{}, "m", "r")

	plan, err := p.Plan(Route{Mode: ModePreferRO})
	require.NoError(t, err)

	var names []string
	for a := range plan {
		names = append(names, a.Name)
		assert.Same(t, connOf(p, a.Name), a.Doer)
	}
	assert.Equal(t, []string{"r", "m"}, names)
}

// The plan stays bound to its snapshot when roles change.
func TestPool_PlanBoundToSnapshot(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster, "b": RoleReplica})
	p := newSilentPool(t, d, Opts[zone]{}, "a", "b")

	old, err := p.Plan(Route{Mode: ModeRW})
	require.NoError(t, err)

	d.push("a", RoleReplica)
	d.push("b", RoleMaster)
	require.Eventually(t, func() bool {
		st, _ := p.Instance("b")
		return st.Role == RoleMaster
	}, time.Second, 5*time.Millisecond)

	fresh, err := p.Plan(Route{Mode: ModeRW})
	require.NoError(t, err)

	names := func(plan func(func(Attempt) bool)) []string {
		var out []string
		for a := range plan {
			out = append(out, a.Name)
		}
		return out
	}
	assert.Equal(t, []string{"a"}, names(old), "the old plan follows the old snapshot")
	assert.Equal(t, []string{"b"}, names(fresh))
}

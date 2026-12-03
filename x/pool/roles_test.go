package pool

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A periodic check that started before a push does not
// overwrite the pushed role.
func TestPool_PushedRoleWinsOverStaleCheck(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster})
	p := newSilentPool(t, d, Opts[zone]{}, "a")

	release := d.holdNext("a")
	require.NoError(t, p.Refresh("a"))
	select {
	case <-d.started:
	case <-time.After(time.Second):
		t.Fatal("the check has not started")
	}

	d.push("a", RoleReplica)
	require.Eventually(t, func() bool {
		st, _ := p.Instance("a")
		return st.Role == RoleReplica
	}, time.Second, 10*time.Millisecond)

	// The check finishes with the role it saw before the push.
	release <- RoleMaster
	assert.Never(t, func() bool {
		st, _ := p.Instance("a")
		return st.Role != RoleReplica
	}, 200*time.Millisecond, 10*time.Millisecond)
}

// A failed role check counts as a failure, like a failed connection attempt.
func TestPool_FailedRoleCheckCountsAsFailure(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster})
	p := newSilentPool(t, d, Opts[zone]{CheckTimeout: 50 * time.Millisecond}, "a")

	downs := make(chan InstanceState[zone], 1)
	cancel := p.Subscribe(func(ev Event[zone]) {
		if ev.Kind == EventDown {
			select {
			case downs <- ev.New:
			default:
			}
		}
	})
	defer cancel()

	_ = d.holdNext("a") // Never released: the check times out.
	require.NoError(t, p.Refresh("a"))

	select {
	case st := <-downs:
		assert.Equal(t, uint32(1), st.Failures)
		require.ErrorIs(t, st.Err, context.DeadlineExceeded)
	case <-time.After(2 * time.Second):
		t.Fatal("the failed check is not reported")
	}
}

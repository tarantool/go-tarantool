package pool

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
)

func TestPool_NewWatcher(t *testing.T) {
	p, _ := newTestPool(t, "a")

	w, err := p.NewWatcher("key", func(tarantool.WatchEvent) {}, ModeRW)
	require.NoError(t, err)
	w.Unregister()
	w.Unregister()

	require.NoError(t, p.Close())
	_, err = p.NewWatcher("key", func(tarantool.WatchEvent) {}, ModeRW)
	require.ErrorIs(t, err, ErrClosed)
}

func TestPoolWatcher_Matches(t *testing.T) {
	tests := []struct {
		mode Mode
		role Role
		want bool
	}{
		{ModeRW, RoleMaster, true},
		{ModeRW, RoleReplica, false},
		{ModeRO, RoleReplica, true},
		{ModeRO, RoleMaster, false},
		{ModeAny, RoleMaster, true},
		{ModeAny, RoleReplica, true},
		{ModePreferRO, RoleMaster, true},
		{ModePreferRW, RoleReplica, true},
	}
	for _, tc := range tests {
		w := &poolWatcher{mode: tc.mode}
		assert.Equal(t, tc.want, w.matches(tc.role), "%s/%s", tc.mode, tc.role)
	}
}

// A pool watcher is registered only on the connections of the
// mode, also when roles change right after NewWatcher.
func TestPoolWatcher_FollowsRoles(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster, "b": RoleReplica})
	p := newSilentPool(t, d, Opts[zone]{}, "a", "b")

	w, err := p.NewWatcher("key", func(tarantool.WatchEvent) {}, ModeRW)
	require.NoError(t, err)
	defer w.Unregister()
	pw := w.(*poolWatcher)

	watchedOnly := func(name string) func() bool {
		return func() bool {
			pw.mu.Lock()
			defer pw.mu.Unlock()
			_, ok := pw.conns[connOf(p, name)]
			return ok && len(pw.conns) == 1
		}
	}

	// Change the roles right away, before the registration is done.
	d.push("a", RoleReplica)
	d.push("b", RoleMaster)
	assert.Eventually(t, watchedOnly("b"), time.Second, 10*time.Millisecond)

	d.push("b", RoleReplica)
	d.push("a", RoleMaster)
	assert.Eventually(t, watchedOnly("a"), time.Second, 10*time.Millisecond)
}

// NewWatcher races with role changes; afterwards every
// watcher must be registered only on the current master.
func TestPoolWatcher_RacesRoleChange(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster, "b": RoleReplica})
	p := newSilentPool(t, d, Opts[zone]{}, "a", "b")

	master := "a"
	for i := range 200 {
		replica := "b"
		if master == "b" {
			replica = "a"
		}

		created := make(chan *poolWatcher, 1)
		go func() {
			w, err := p.NewWatcher("key", func(tarantool.WatchEvent) {}, ModeRW)
			if err != nil {
				created <- nil
				return
			}
			created <- w.(*poolWatcher)
		}()
		// Swap the roles concurrently with NewWatcher.
		d.push(master, RoleReplica)
		d.push(replica, RoleMaster)
		master = replica

		pw := <-created
		require.NotNil(t, pw)
		ok := assert.Eventually(t, func() bool {
			pw.mu.Lock()
			defer pw.mu.Unlock()
			_, onMaster := pw.conns[connOf(p, master)]
			return onMaster && len(pw.conns) == 1
		}, time.Second, 5*time.Millisecond, "iteration %d: the watcher is not only on %s", i, master)
		pw.Unregister()
		if !ok {
			return
		}
	}
}

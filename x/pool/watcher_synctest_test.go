//go:build go1.25

package pool

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

func TestPoolWatcher_UnregisterWaitsForCallback(t *testing.T) {
	for _, first := range []string{"unregister", "role change"} {
		t.Run(first, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				inst := pooltest.NewInstance("a")
				m := msNewMonitor("a")
				p := msNewFakePool(t, m, inst)
				ctl := m.ctl["a"]
				ctl.started(t)
				ctl.set(t, Status{Role: RoleMaster})

				started := make(chan struct{})
				release := make(chan struct{})
				w, err := p.NewWatcher("key", func(tarantool.WatchEvent) {
					close(started)
					<-release
				}, ModeRW)
				require.NoError(t, err)
				<-started
				if first == "role change" {
					ctl.set(t, Status{Role: RoleReplica})
				} else {
					go w.Unregister()
				}
				synctest.Wait()

				returned := false
				go func() {
					w.Unregister()
					returned = true
				}()
				synctest.Wait()
				assert.False(t, returned, "Unregister returned while the callback was running")
				close(release)
				synctest.Wait()
				assert.True(t, returned)
			})
		})
	}
}

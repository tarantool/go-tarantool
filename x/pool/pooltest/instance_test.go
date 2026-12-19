package pooltest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/pool"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

func newPool(t *testing.T, opts pool.Opts[struct{}],
	insts ...*pooltest.Instance) *pool.Pool[struct{}] {
	t.Helper()
	var members []pool.Instance[struct{}]
	for _, i := range insts {
		members = append(members, pool.Instance[struct{}]{Name: i.Name(), Dialer: i.Dialer()})
	}
	p, err := pool.New(opts, members...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, p.WaitFor(ctx, pool.AllReady[struct{}]))
	return p
}

func TestInstance_RoutesByRole(t *testing.T) {
	master := pooltest.NewInstance("master")
	replica := pooltest.NewInstance("replica")
	replica.SetReadOnly(true)
	p := newPool(t, pool.Opts[struct{}]{}, master, replica)

	st, _ := p.Instance("replica")
	assert.Equal(t, pool.RoleReplica, st.Role)

	for range 3 {
		_, err := p.Do(tarantool.NewCallRequest("write"), pool.ModeRW).Get()
		require.NoError(t, err)
	}
	_, err := p.Do(tarantool.NewCallRequest("read"), pool.ModeRO).Get()
	require.NoError(t, err)

	assert.Equal(t, 3, master.Served(iproto.IPROTO_CALL))
	assert.Equal(t, 1, replica.Served(iproto.IPROTO_CALL))
}

func TestInstance_RoleChangeIsPushed(t *testing.T) {
	a := pooltest.NewInstance("a")
	b := pooltest.NewInstance("b")
	b.SetReadOnly(true)
	// Periodic checks are off: the change must come by the box.status push.
	p := newPool(t, pool.Opts[struct{}]{CheckInterval: time.Hour}, a, b)

	a.SetReadOnly(true)
	b.SetReadOnly(false)
	assert.Eventually(t, func() bool {
		sa, _ := p.Instance("a")
		sb, _ := p.Instance("b")
		return sa.Role == pool.RoleReplica && sb.Role == pool.RoleMaster
	}, 2*time.Second, 5*time.Millisecond)
}

func TestInstance_DownAndUp(t *testing.T) {
	a := pooltest.NewInstance("a")
	p := newPool(t, pool.Opts[struct{}]{
		Reconnect: pool.ExponentialBackoff{Min: 10 * time.Millisecond, Max: 20 * time.Millisecond},
	}, a)

	a.Down()
	// The connection is closed first, then reconnection attempts fail.
	require.Eventually(t, func() bool {
		st, _ := p.Instance("a")
		return st.Health == pool.HealthDown && errors.Is(st.Err, pooltest.ErrDown)
	}, 2*time.Second, 5*time.Millisecond)
	assert.Zero(t, a.Conns())

	a.Up()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, p.WaitInstance(ctx, "a"))
	assert.Equal(t, 1, a.Conns())
}

func TestInstance_Broadcast(t *testing.T) {
	a := pooltest.NewInstance("a")
	p := newPool(t, pool.Opts[struct{}]{}, a)

	values := make(chan any, 4)
	w, err := p.NewWatcher("config", func(ev tarantool.WatchEvent) {
		if ev.Value != nil {
			values <- ev.Value
		}
	}, pool.ModeAny)
	require.NoError(t, err)
	defer w.Unregister()

	a.Broadcast("config", "v1")
	a.Broadcast("config", "v2")

	var got []any
	for len(got) == 0 || got[len(got)-1] != "v2" {
		select {
		case v := <-values:
			got = append(got, v)
		case <-time.After(2 * time.Second):
			t.Fatalf("no v2, got %v", got)
		}
	}
}

func TestInstance_SetResult(t *testing.T) {
	a := pooltest.NewInstance("a")
	a.SetResult("ok", 42)
	p := newPool(t, pool.Opts[struct{}]{}, a)

	data, err := p.Do(tarantool.NewEvalRequest("return 'ok', 42"), pool.ModeRW).Get()
	require.NoError(t, err)
	assert.Equal(t, []any{"ok", int8(42)}, data)
}

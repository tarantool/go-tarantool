package pool

import (
	"context"
	"iter"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
)

// silentServer accepts connections and never sends the greeting, like an
// instance with a hung network stack.
func silentServer(t *testing.T) string {
	t.Helper()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = l.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
	return l.Addr().String()
}

func TestPool_HungConnectDoesNotBlockPool(t *testing.T) {
	addr := silentServer(t)
	d := newGateDialer()
	d.open()

	p, err := New(Opts[zone]{
		ConnectTimeout: 300 * time.Millisecond,
		Reconnect:      ExponentialBackoff{Min: 10 * time.Millisecond, Max: 50 * time.Millisecond},
	},
		Instance[zone]{Name: "hung", Dialer: tarantool.NetDialer{Address: addr}},
		Instance[zone]{Name: "failing", Dialer: d},
	)
	require.NoError(t, err)
	defer func() { _ = p.Close() }()

	// The failing instance settles while the hung one is still dialing.
	require.NoError(t, p.WaitFor(waitCtx(t), func(states iter.Seq[InstanceState[zone]]) bool {
		for st := range states {
			if st.Name == "failing" {
				return st.Health == HealthDown
			}
		}
		return false
	}))
	st, _ := p.Instance("hung")
	assert.Equal(t, HealthConnecting, st.Health, "the hung dial is still in progress")

	// Reading the state never waits for the network.
	start := time.Now()
	for range 100 {
		_ = p.Summary()
		_ = p.IsReady(ModeAny)
	}
	assert.Less(t, time.Since(start), 100*time.Millisecond)

	// ConnectTimeout bounds the hung attempt.
	require.NoError(t, p.WaitFor(waitCtx(t), AllSettled[zone]))
	st, _ = p.Instance("hung")
	assert.Equal(t, HealthDown, st.Health)
	require.ErrorIs(t, st.Err, context.DeadlineExceeded)

	// Close does not wait for a hung dial longer than ConnectTimeout.
	start = time.Now()
	require.NoError(t, p.Close())
	assert.Less(t, time.Since(start), time.Second)
}

// ConnectTimeout bounds the schema loading too. The instance
// completes the handshake and never answers the schema requests, and the
// connection has no request timeout.
func TestPool_ConnectTimeoutCoversSchemaLoading(t *testing.T) {
	inst := Instance[zone]{
		Name:   "a",
		Dialer: silentDialer{name: "a"},
		Opts:   tarantool.Opts{}, // Timeout is zero, the schema is loaded.
	}
	p, err := New(Opts[zone]{
		ConnectTimeout: 200 * time.Millisecond,
		Reconnect:      ExponentialBackoff{Min: time.Hour},
	}, inst)
	require.NoError(t, err)

	require.NoError(t, p.WaitFor(waitCtx(t), AllSettled[zone]))
	st, _ := p.Instance("a")
	assert.Equal(t, HealthDown, st.Health)
	require.ErrorIs(t, st.Err, context.DeadlineExceeded)

	start := time.Now()
	require.NoError(t, p.Close())
	assert.Less(t, time.Since(start), time.Second)
}

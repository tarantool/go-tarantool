package tarantool

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A reconnect can acquire the only slot for box.shutdown before linking
// its WATCH. Timing out a waiting request must leave that slot alone or
// completing the WATCH will block under the connection mutex.
func TestConnection_rateLimit_waitingRequestTimeout(t *testing.T) {
	conn := newTestConnection()
	conn.opts = Opts{
		Concurrency:  1,
		Timeout:      10 * time.Millisecond,
		RateLimit:    1,
		RLimitAction: RLimitWait,
	}
	conn.state = connConnected
	conn.shard = make([]connShard, 1)
	for i := range conn.shard[0].requests {
		list := &conn.shard[0].requests[i]
		list.last = &list.first
	}
	conn.control = make(chan struct{})
	defer close(conn.control)
	conn.rlimit = make(chan struct{}, 1)
	conn.rlimit <- struct{}{} // The WATCH owns the slot.

	go conn.timeouts()
	result := make(chan error, 1)
	go func() {
		_, err := conn.Do(NewPingRequest()).Get()
		result <- err
	}()
	select {
	case err := <-result:
		require.ErrorIs(t, err, ErrTimeouted)
	case <-time.After(time.Second):
		t.Fatal("request did not time out while waiting for a slot")
	}

	// The waiter can wake before markDone finishes accounting.
	require.Eventually(t, func() bool {
		return conn.requestCnt.Load() == 0
	}, time.Second, time.Millisecond)
	require.Len(t, conn.rlimit, 1, "the waiting request released the WATCH slot")
}

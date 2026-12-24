package tarantool

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestConnection_rateLimit_tokenReleasedOnRefusedRequest verifies that a
// request refused before it was added to a request list gives its rate limit
// token back.
//
// With RLimitDrop the token is taken at the very beginning of newFuture(), but
// such a request is never passed to markDone(), which is the only place that
// drains the rate limit channel. A leaked token is never returned, so after
// Opts.RateLimit refused requests the connection refuses everything with
// CodeRateLimited, even when it is healthy again.
func TestConnection_rateLimit_tokenReleasedOnRefusedRequest(t *testing.T) {
	const rateLimit = 2

	// Nothing breaks the connection here, so the stub stays idle.
	conn, err := Connect(t.Context(), &stubDialer{}, Opts{
		Timeout:      1000 * time.Second, // Avoid pings.
		SkipSchema:   true,
		RateLimit:    rateLimit,
		RLimitAction: RLimitDrop,
	})
	require.NoError(t, err)
	require.NotNil(t, conn)
	defer func() { _ = conn.Close() }()

	// Pretend that the connection is broken: requests are refused before
	// they reach a request list.
	atomic.StoreUint32(&conn.state, connDisconnected)

	for i := range rateLimit * 2 {
		_, err := conn.Do(NewPingRequest()).Get()
		require.Error(t, err)
		require.NotErrorIsf(t, err, ErrRateLimited,
			"request %d must not be rate limited: a refused request has to "+
				"give its rate limit token back", i)
		require.ErrorIsf(t, err, ErrConnectionNotReady, "request %d", i)
	}

	assert.Emptyf(t, conn.rlimit, "%s",
		"a refused request must not hold a rate limit token")
	assert.Equal(t, int64(0), conn.requestCnt.Load(),
		"a refused request must not be counted as active")
}

// TestConnection_rateLimit_tokenReleasedOnCancelledContext is the same check
// for a request whose context is already done when it reaches newFuture():
// it is not added to a request list either.
func TestConnection_rateLimit_tokenReleasedOnCancelledContext(t *testing.T) {
	const rateLimit = 2

	// Nothing breaks the connection here, so the stub stays idle.
	conn, err := Connect(t.Context(), &stubDialer{}, Opts{
		Timeout:      1000 * time.Second, // Avoid pings.
		SkipSchema:   true,
		RateLimit:    rateLimit,
		RLimitAction: RLimitDrop,
	})
	require.NoError(t, err)
	require.NotNil(t, conn)
	defer func() { _ = conn.Close() }()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	for i := range rateLimit * 2 {
		_, err := conn.Do(NewPingRequest().Context(ctx)).Get()
		require.Error(t, err)
		require.NotErrorIsf(t, err, ErrRateLimited,
			"request %d must not be rate limited: a request with a done "+
				"context has to give its rate limit token back", i)
		require.ErrorIsf(t, err, context.Canceled, "request %d", i)
	}

	assert.Emptyf(t, conn.rlimit, "%s",
		"a request with a done context must not hold a rate limit token")
	assert.Equal(t, int64(0), conn.requestCnt.Load(),
		"a request with a done context must not be counted as active")
}

func TestConnection_rateLimit_cancelWhileWaiting(t *testing.T) {
	conn, err := Connect(t.Context(), &stubDialer{}, Opts{
		Timeout: time.Hour, SkipSchema: true, RateLimit: 1, RLimitAction: RLimitWait,
	})
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	first := conn.Do(NewPingRequest()) // The stub never replies.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := conn.Do(NewPingRequest().Context(ctx)).Get()
		done <- err
	}()
	require.Eventually(t, func() bool { return allLinkedFutures(conn) == 2 },
		time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("the canceled request is still waiting for a slot")
	}
	require.Len(t, conn.rlimit, 1)
	require.Equal(t, int64(1), conn.InFlight())
	require.NoError(t, conn.Close())
	_, err = first.Get()
	require.ErrorIs(t, err, ErrConnectionClosed)
	require.Empty(t, conn.rlimit)
	require.Zero(t, conn.InFlight())
}

// TestConnection_rateLimit_waitingRequestsCompletedByReconnect verifies that
// a reconnect completes the requests that wait for a rate limit token, and
// that every token is given back.
//
// With RLimitWait a request takes its token after it is added to a request
// list, so a reconnect may complete it before it gets the token. markDone()
// used to give a token back for every completed request: it took the token of
// another request or, with no token left, blocked forever while it held the
// locks of the shards, and the connection hung.
func TestConnection_rateLimit_waitingRequestsCompletedByReconnect(t *testing.T) {
	const (
		rateLimit = 2
		requests  = 40
		rounds    = 20
	)

	for round := range rounds {
		dialer := &stubDialer{}
		conn, err := Connect(t.Context(), dialer, Opts{
			Timeout:      1000 * time.Second, // Avoid pings.
			Reconnect:    time.Millisecond,
			SkipSchema:   true,
			Concurrency:  4,
			RateLimit:    rateLimit,
			RLimitAction: RLimitWait,
		})
		require.NoError(t, err)

		var wg sync.WaitGroup
		for range requests {
			wg.Add(1)
			go func() {
				defer wg.Done()
				// The connection answers nothing, so every request is
				// completed by the reconnect below.
				_, _ = conn.Do(NewPingRequest()).Get()
			}()
		}
		// Every request has to reach a request list of the first
		// connection: a request sent after the reconnect waits for a
		// response that never comes.
		require.Eventually(t, func() bool { return allLinkedFutures(conn) == requests },
			5*time.Second, time.Millisecond, "the requests did not reach the request lists")

		close(dialer.conn(1).gate)

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("round %d: the requests were not completed by the reconnect", round)
		}

		require.NoError(t, conn.Close())
		assert.Emptyf(t, conn.rlimit, "round %d: a rate limit token is not given back", round)
		assert.Equalf(t, int64(0), conn.requestCnt.Load(),
			"round %d: a request is still counted as active", round)
	}
}

// allLinkedFutures counts the futures in the request lists of all the shards
// of the connection.
func allLinkedFutures(conn *Connection) int {
	n := 0
	for i := range conn.shard {
		shard := &conn.shard[i]
		shard.rmut.Lock()
		for _, requests := range []*[requestsMap]futureList{
			&shard.requests, &shard.requestsWithCtx,
		} {
			for pos := range requests {
				for fut := requests[pos].first; fut != nil; fut = fut.next {
					n++
				}
			}
		}
		shard.rmut.Unlock()
	}
	return n
}

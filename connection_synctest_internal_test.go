//go:build go1.25

package tarantool

import (
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"
)

// drainChan returns every value buffered in ch at the moment of the call.
func drainChan[T any](ch <-chan T) []T {
	var values []T
	for {
		select {
		case v := <-ch:
			values = append(values, v)
		default:
			return values
		}
	}
}

// Unlike a user request, the internal shutdown watch must not wait for a
// token while the reconnect holds conn.mutex.
func TestConn_dial_shutdownWatcherFailure_synctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const reconnect = 10 * time.Millisecond

		dialer := &stubDialer{
			opts: stubDialerOpts{
				info: func(dial int) ProtocolInfo {
					info := ProtocolInfo{
						Auth:    ChapSha1Auth,
						Version: ProtocolVersion(6),
					}
					if dial > 1 {
						// Only the second and later connections report the
						// watchers support, so that the shutdown watcher is
						// registered on a reconnect.
						info.Features = []iproto.Feature{
							iproto.IPROTO_FEATURE_WATCHERS,
						}
					}
					return info
				},
			},
		}

		logs := make(chan string, 100)
		notify := make(chan ConnEvent, 100)
		conn, err := Connect(t.Context(), dialer, Opts{
			Reconnect:     reconnect,
			MaxReconnects: 0, // Infinite.
			SkipSchema:    true,
			RateLimit:     1,
			RLimitAction:  RLimitWait,
			Notify:        notify,
			Logger:        slog.New(&recordingHandler{msgs: logs}),
		})
		require.NoError(t, err)
		require.NotNil(t, conn)
		defer func() {
			_ = conn.Close()
			// A reconnect loop waiting for its ticker does not watch the
			// connection state. Let it wake up and exit, otherwise a failed
			// assertion ends with a bubble deadlock panic that aborts the
			// whole test binary.
			time.Sleep(2 * reconnect)
		}()

		require.True(t, conn.ConnectedNow())
		conn.mutex.Lock()
		watcher := conn.shutdownWatcher
		conn.mutex.Unlock()
		require.Nil(t, watcher,
			"the first connection does not support watchers")

		// Saturate the rate limiter, so that the watch request of the
		// shutdown watcher is dropped on the next dial.
		conn.rlimit <- struct{}{}

		// Break the first connection and let the reconnect settle.
		close(dialer.conn(1).gate)
		synctest.Wait()
		// Capture the notifications before releasing the token. On failure
		// the release lets dial finish so cleanup can still take conn.mutex.
		messages := drainChan(logs)
		events := drainChan(notify)
		<-conn.rlimit
		synctest.Wait()

		require.NotNil(t, dialer.conn(2), "expected a reconnect")
		require.True(t, conn.ConnectedNow())
		assert.Contains(t, messages, LogMsgShutdownWatcherFailed,
			"expected a warning about the shutdown watcher")

		connected := 0
		for _, event := range events {
			if event.Kind == Connected {
				connected++
			}
		}
		// One event for the first connection and one for the reconnect.
		assert.Equal(t, 2, connected,
			"expected a Connected event for the reestablished connection")

		require.Nil(t, conn.shutdownWatcher)
		_, ok := conn.watchMap.Load(shutdownEventKey)
		require.False(t, ok, "a failed registration must leave no watch state")

		// A user subscribing to the same key can be waiting for a slot.
		// The next internal registration must not wait for that user either.
		conn.rlimit <- struct{}{}
		var user Watcher
		var userErr error
		go func() {
			user, userErr = conn.NewWatcher(shutdownEventKey, func(WatchEvent) {})
		}()
		synctest.Wait()
		_, pending := conn.watchMap.Load(shutdownEventKey)
		assert.True(t, pending)
		assert.Nil(t, user)

		go func() {
			conn.mutex.Lock()
			defer conn.mutex.Unlock()
			conn.registerShutdownWatcher()
		}()
		synctest.Wait()
		messages = drainChan(logs)
		<-conn.rlimit
		synctest.Wait()
		require.NoError(t, userErr)
		require.NotNil(t, user)
		user.Unregister()
		assert.Contains(t, messages, LogMsgShutdownWatcherFailed)
		assert.Nil(t, conn.shutdownWatcher)

		close(dialer.conn(2).gate)
		synctest.Wait()
		require.NotNil(t, conn.shutdownWatcher, "the next reconnect must retry")
	})
}

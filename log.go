package tarantool

import "github.com/tarantool/go-tarantool/v3/internal/logging"

const (
	// LogMsgReconnectFailed is a log message emitted when a reconnection
	// attempt fails.
	LogMsgReconnectFailed = "reconnect failed"
	// LogMsgLastReconnectFailed is a log message emitted when the last
	// allowed reconnection attempt fails and the connection gives up.
	LogMsgLastReconnectFailed = "last reconnect failed, giving up"
	// LogMsgUnexpectedRequestId is a log message emitted when a response
	// with an unrecognized request ID is received.
	LogMsgUnexpectedRequestId = "unexpected request ID in response"
	// LogMsgWatchEventReadFailed is a log message emitted when decoding
	// of a watch event from the server fails.
	LogMsgWatchEventReadFailed = "failed to decode watch event"
	// LogMsgPushUnsupported is a log message emitted when the server sends
	// a push message but box.session.push() is not supported.
	LogMsgPushUnsupported = "unsupported box.session.push()"
	// LogMsgShutdownWatcherFailed is a log message emitted when the
	// "box.shutdown" event watcher could not be registered on a new
	// connection. The connection stays usable, but it does not support
	// graceful shutdown until a reconnect registers the watcher.
	LogMsgShutdownWatcherFailed = "failed to subscribe to box.shutdown"
)

const (
	// LogKeyAttempt is a log key for the current reconnection attempt number.
	LogKeyAttempt = "attempt"
	// LogKeyMaxAttempts is a log key for the maximum number of reconnection
	// attempts.
	LogKeyMaxAttempts = "max_attempts"
	// LogKeyError is a log key for an error value.
	LogKeyError = logging.KeyError
	// LogKeyRequestId is a log key for an IPROTO request ID.
	LogKeyRequestId = "request_id"
	// LogKeyAddress is a log key for a connection address.
	LogKeyAddress = logging.KeyAddress
)

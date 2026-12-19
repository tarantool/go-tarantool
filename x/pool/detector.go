package pool

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
)

const boxStatusKey = "box.status"

// ErrWatchUnsupported is returned by RoleWatcher.WatchRole when the
// connection does not support push notifications. The pool then relies on
// periodic checks only.
var ErrWatchUnsupported = errors.New("pool: role watching is not supported")

var (
	errIncorrectStatusResponse = errors.New("pool: incorrect box status response")
	errInstanceNotRunning      = errors.New("pool: instance is not running")
)

// RoleDetector detects the role of an instance behind a connection.
type RoleDetector interface {
	// Detect returns the current role. The pool calls it right after a
	// connection is established and then every Opts.CheckInterval.
	Detect(ctx context.Context, conn *tarantool.Connection) (Role, error)
}

// RoleWatcher is an optional interface of a RoleDetector. If the detector
// implements it, the pool also subscribes to role changes and does not wait
// for the next periodic check.
type RoleWatcher interface {
	// WatchRole calls update on every role change until stop is called.
	// It returns ErrWatchUnsupported if the connection does not support
	// push notifications.
	WatchRole(conn *tarantool.Connection, update func(Role, error)) (stop func(), err error)
}

// BoxStatusDetector detects roles by the box.status event (with a fallback to
// box.info for old instances) and subscribes to its changes.
type BoxStatusDetector struct{}

var (
	_ RoleDetector = BoxStatusDetector{}
	_ RoleWatcher  = BoxStatusDetector{}
)

// Detect returns the role reported by box.status or box.info.
func (BoxStatusDetector) Detect(ctx context.Context, conn *tarantool.Connection) (Role, error) {
	var (
		roField string
		data    []any
		err     error
	)

	if hasFeature(conn, iproto.IPROTO_FEATURE_WATCH_ONCE) {
		roField = "is_ro"
		data, err = conn.Do(tarantool.NewWatchOnceRequest(boxStatusKey).Context(ctx)).Get()
	} else {
		roField = "ro"
		data, err = conn.Do(tarantool.NewCallRequest("box.info").Context(ctx)).Get()
	}
	if err != nil {
		return RoleUnknown, err
	}
	if len(data) < 1 {
		return RoleUnknown, errIncorrectStatusResponse
	}
	return parseStatus(data[0], roField)
}

// WatchRole subscribes to box.status events.
func (BoxStatusDetector) WatchRole(conn *tarantool.Connection,
	update func(Role, error)) (func(), error) {
	if !hasFeature(conn, iproto.IPROTO_FEATURE_WATCHERS) {
		return nil, ErrWatchUnsupported
	}

	watcher, err := conn.NewWatcher(boxStatusKey, func(event tarantool.WatchEvent) {
		if event.Value == nil {
			// The first event may come before box.status is set.
			return
		}
		update(parseStatus(event.Value, "is_ro"))
	})
	if err != nil {
		return nil, err
	}
	return watcher.Unregister, nil
}

func parseStatus(value any, roField string) (Role, error) {
	field := func(name string) (any, bool) {
		switch m := value.(type) {
		case map[any]any:
			v, ok := m[name]
			return v, ok
		case map[string]any:
			v, ok := m[name]
			return v, ok
		default:
			return nil, false
		}
	}

	status, ok := field("status")
	if !ok {
		return RoleUnknown, errIncorrectStatusResponse
	}
	if status != "running" {
		return RoleUnknown, fmt.Errorf("%w: status %v", errInstanceNotRunning, status)
	}

	ro, ok := field(roField)
	if !ok {
		return RoleUnknown, errIncorrectStatusResponse
	}
	switch ro {
	case false:
		return RoleMaster, nil
	case true:
		return RoleReplica, nil
	default:
		return RoleUnknown, errIncorrectStatusResponse
	}
}

func hasFeature(conn *tarantool.Connection, feature iproto.Feature) bool {
	return slices.Contains(conn.ProtocolInfo().Features, feature)
}

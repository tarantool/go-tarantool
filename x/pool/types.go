package pool

import (
	"fmt"
	"time"

	"github.com/tarantool/go-tarantool/v3"
)

// Mode selects instances for a request by their role.
type Mode uint8

const (
	// ModeAny allows any instance.
	ModeAny Mode = iota
	// ModeRW allows only masters.
	ModeRW
	// ModeRO allows only replicas.
	ModeRO
	// ModePreferRW prefers masters and falls back to replicas.
	ModePreferRW
	// ModePreferRO prefers replicas and falls back to masters.
	ModePreferRO
)

// String returns a mode name.
func (m Mode) String() string {
	switch m {
	case ModeAny:
		return "any"
	case ModeRW:
		return "rw"
	case ModeRO:
		return "ro"
	case ModePreferRW:
		return "prefer_rw"
	case ModePreferRO:
		return "prefer_ro"
	default:
		return fmt.Sprintf("Mode(%d)", uint8(m))
	}
}

// Role is an actual role of an instance.
type Role uint8

const (
	// RoleUnknown means that the role is not known yet.
	RoleUnknown Role = iota
	// RoleMaster is a writable instance.
	RoleMaster
	// RoleReplica is a read-only instance.
	RoleReplica
)

// String returns a role name.
func (r Role) String() string {
	switch r {
	case RoleUnknown:
		return "unknown"
	case RoleMaster:
		return "master"
	case RoleReplica:
		return "replica"
	default:
		return fmt.Sprintf("Role(%d)", uint8(r))
	}
}

// Health is a connection state of an instance.
type Health uint8

const (
	// HealthConnecting means that the first connection attempt has not
	// finished yet.
	HealthConnecting Health = iota
	// HealthReady means that the instance is connected, its role is known
	// and Opts.OnConnect succeeded. Only ready instances receive requests.
	HealthReady
	// HealthDown means that at least one attempt was made and the instance
	// is unavailable now. InstanceState.Err holds the reason.
	HealthDown
	// HealthParked means that the pool is deactivated and does not connect
	// to the instance on purpose.
	HealthParked
)

// String returns a health name.
func (h Health) String() string {
	switch h {
	case HealthConnecting:
		return "connecting"
	case HealthReady:
		return "ready"
	case HealthDown:
		return "down"
	case HealthParked:
		return "parked"
	default:
		return fmt.Sprintf("Health(%d)", uint8(h))
	}
}

// Route describes where to send a request.
type Route struct {
	// Mode selects instances by their role.
	Mode Mode
	// Hint is an opaque value for custom balancers, for example a vshard
	// call policy. Built-in balancers ignore it.
	Hint any
}

// Instance is a configuration of a pool member.
type Instance[M any] struct {
	// Name is a unique name of the instance in the pool.
	Name string
	// Dialer creates connections to the instance.
	Dialer tarantool.Dialer
	// Opts configures connections to the instance. Reconnect, MaxReconnects
	// and Notify must be zero: the pool manages reconnection itself.
	Opts tarantool.Opts
	// Meta is user metadata. The pool does not interpret it; balancers and
	// subscribers do.
	//
	// Meta is shared with balancers, subscribers and readers of the pool
	// state without copying. If M holds maps, slices or pointers, do not
	// modify them after passing Meta to the pool: pass a new value to
	// UpdateMeta instead.
	Meta M
}

// ServerInfo describes the server side of a ready connection.
type ServerInfo struct {
	// Protocol is the protocol information negotiated with the instance.
	Protocol tarantool.ProtocolInfo
}

// InstanceState is an immutable snapshot of an instance state.
type InstanceState[M any] struct {
	// Name is the instance name.
	Name string
	// Meta is the instance metadata.
	Meta M
	// Role is the actual role reported by the instance.
	Role Role
	// Health is the connection state.
	Health Health
	// Err is the last connection or role check error, or the error that
	// fenced the instance. For a closed connection it wraps the reason
	// reported by the connection, if any.
	Err error
	// Since is the time of the last Role or Health change.
	Since time.Time
	// Fenced reports whether the ready instance is excluded from routing
	// because it rejects requests, see Opts.Fence. Requests bound to its
	// connection and DoOn still reach it.
	Fenced bool
	// FencedUntil is the time when the fence expires. It is zero unless
	// the instance is fenced.
	FencedUntil time.Time

	// Attempts is the total number of connection attempts. Like Failures
	// and Err, it is read from the instance when the state is requested,
	// so a failed attempt does not publish a new snapshot.
	Attempts uint64
	// Failures is the number of consecutive failed attempts or checks.
	Failures uint32
	// ConnectedAt is the time of the last successful connection. It is zero
	// if the instance has never been connected.
	ConnectedAt time.Time
	// CheckLatency is the duration of the last role check. It is a rough
	// round-trip time estimate.
	CheckLatency time.Duration
	// InFlight is the number of requests sent to the ready instance and not
	// completed yet, including the pool's own role checks. It is read from
	// the connection when the state is requested, so it is not reported in
	// events and balancer snapshots. It may lag behind a completed future for
	// a moment.
	InFlight int64
	// Server describes the server side of the current connection.
	Server ServerInfo
}

// Summary is an aggregated state of a pool.
type Summary struct {
	// Total is the number of instances in the pool.
	Total int
	// Ready is the number of ready instances, fenced ones included.
	Ready int
	// Fenced is the number of ready instances that are fenced.
	Fenced int
	// Connecting is the number of instances without a finished first
	// connection attempt.
	Connecting int
	// Down is the number of unavailable instances.
	Down int
	// Parked is the number of instances parked by Deactivate.
	Parked int
	// InFlight is the total number of requests in flight.
	InFlight int64
	// Masters are the names of ready masters. More than one master is a
	// reason to check the cluster.
	Masters []string
}

// EventKind is a kind of a pool event.
type EventKind uint8

const (
	// EventAdded is sent when an instance is added.
	EventAdded EventKind = iota + 1
	// EventReady is sent when an instance becomes ready.
	EventReady
	// EventRoleChanged is sent when a ready instance changes its role.
	EventRoleChanged
	// EventMetaChanged is sent when instance metadata is updated.
	EventMetaChanged
	// EventDown is sent when an instance becomes unavailable.
	EventDown
	// EventParked is sent when an instance is parked by Deactivate.
	EventParked
	// EventRemoved is sent when an instance is removed.
	EventRemoved
	// EventFenced is sent when a ready instance is fenced, see Opts.Fence.
	EventFenced
	// EventUnfenced is sent when a fenced instance returns to routing.
	EventUnfenced
)

// String returns an event kind name.
func (k EventKind) String() string {
	switch k {
	case EventAdded:
		return "added"
	case EventReady:
		return "ready"
	case EventRoleChanged:
		return "role_changed"
	case EventMetaChanged:
		return "meta_changed"
	case EventDown:
		return "down"
	case EventParked:
		return "parked"
	case EventRemoved:
		return "removed"
	case EventFenced:
		return "fenced"
	case EventUnfenced:
		return "unfenced"
	default:
		return fmt.Sprintf("EventKind(%d)", uint8(k))
	}
}

// Event describes a change of an instance state.
type Event[M any] struct {
	// Name is the instance name.
	Name string
	// Kind is the event kind.
	Kind EventKind
	// Old is the state before the change. It is zero for EventAdded.
	Old InstanceState[M]
	// New is the state after the change. It is the last known state for
	// EventRemoved.
	New InstanceState[M]
}

// Outcome is an application-level result of a request, reported by a caller
// to the balancer via Pool.Report.
type Outcome struct {
	// Err is the error returned by the instance, if any.
	Err error
}

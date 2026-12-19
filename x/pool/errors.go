package pool

import "errors"

var (
	// ErrClosed is returned when the pool is closed.
	ErrClosed = errors.New("pool: closed")
	// ErrDeactivated is returned when the pool is deactivated.
	ErrDeactivated = errors.New("pool: deactivated")
	// ErrNoInstance is returned when no ready instance matches a route.
	ErrNoInstance = errors.New("pool: no ready instance for the route")
	// ErrUnknownInstance is returned for an instance name that is not in
	// the pool.
	ErrUnknownInstance = errors.New("pool: unknown instance")
	// ErrInstanceNotReady is returned for an instance that is not ready.
	ErrInstanceNotReady = errors.New("pool: instance is not ready")
	// ErrInstanceExists is returned when an instance with the same name is
	// already in the pool.
	ErrInstanceExists = errors.New("pool: instance already exists")
	// ErrMultipleMasters is returned for write routes when the pool sees
	// more than one master and Opts.MultipleMasters is MultiMasterReject.
	ErrMultipleMasters = errors.New("pool: multiple masters")
	// ErrInvalidInstance is returned for an invalid instance configuration.
	ErrInvalidInstance = errors.New("pool: invalid instance")
	// ErrInvalidOpts is returned for an invalid pool configuration.
	ErrInvalidOpts = errors.New("pool: invalid options")
	// ErrNoActiveCluster is returned by Switch when no target is active.
	ErrNoActiveCluster = errors.New("pool: no active cluster")
	// ErrUnknownTarget is returned by Switch for an unknown target name.
	ErrUnknownTarget = errors.New("pool: unknown switch target")
)

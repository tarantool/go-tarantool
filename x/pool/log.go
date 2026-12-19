package pool

import "github.com/tarantool/go-tarantool/v3/internal/logging"

// Messages of the pool and switch logs. They do not change between
// releases, so logs may be filtered by them.
const (
	// LogMsgInstanceReady is logged at the debug level when an instance
	// becomes ready for the first time or after Activate.
	LogMsgInstanceReady = "instance is ready"
	// LogMsgInstanceRecovered is logged when an instance that was
	// unavailable becomes ready again.
	LogMsgInstanceRecovered = "instance is available again"
	// LogMsgInstanceDown is logged when an instance becomes unavailable.
	LogMsgInstanceDown = "instance is unavailable"
	// LogMsgInstanceStillDown is logged at the debug level on every failed
	// attempt while an instance is unavailable.
	LogMsgInstanceStillDown = "instance is still unavailable"
	// LogMsgRoleChanged is logged when a ready instance changes its role.
	LogMsgRoleChanged = "instance role changed"
	// LogMsgInstanceFenced is logged when an instance is fenced, see
	// Opts.Fence. While it keeps rejecting requests, the next fencings are
	// logged at the debug level as LogMsgInstanceStillFenced.
	LogMsgInstanceFenced = "instance is fenced"
	// LogMsgInstanceStillFenced is logged at the debug level when an
	// instance is fenced again in a row or a probe extends its fence.
	LogMsgInstanceStillFenced = "instance is still fenced"
	// LogMsgInstanceFenceExpired is logged at the debug level when the
	// fence of an instance expires without a probe: the next request checks
	// the instance.
	LogMsgInstanceFenceExpired = "instance fence expired"
	// LogMsgInstanceUnfenced is logged when a fenced instance is known to
	// serve requests again: a request or a probe has succeeded.
	LogMsgInstanceUnfenced = "instance is not fenced anymore"
	// LogMsgMultipleMasters is logged when more than one ready master
	// appears.
	LogMsgMultipleMasters = "multiple masters"
	// LogMsgMultipleMastersResolved is logged when at most one ready master
	// remains after LogMsgMultipleMasters.
	LogMsgMultipleMastersResolved = "multiple masters resolved"
	// LogMsgWatchRoleFailed is logged when the pool fails to subscribe to
	// role changes of an instance and relies on periodic checks.
	LogMsgWatchRoleFailed = "failed to watch the instance role"
	// LogMsgWatcherFailed is logged when a pool watcher fails to register
	// on an instance.
	LogMsgWatcherFailed = "failed to register a watcher"
	// LogMsgInstanceAdded is logged when Add adds an instance.
	LogMsgInstanceAdded = "instance added"
	// LogMsgInstanceRemoved is logged when Remove removes an instance.
	LogMsgInstanceRemoved = "instance removed"
	// LogMsgPoolDeactivated is logged when Deactivate parks the pool.
	LogMsgPoolDeactivated = "pool deactivated"
	// LogMsgPoolActivated is logged when Activate resumes the pool.
	LogMsgPoolActivated = "pool activated"
	// LogMsgPoolClosed is logged when Close or Shutdown stops the pool.
	LogMsgPoolClosed = "pool closed"

	// LogMsgSwitchSourceStopped is logged when the active source of a
	// Switch stops with an error.
	LogMsgSwitchSourceStopped = "active source stopped"
	// LogMsgSwitchUnknownTarget is logged when the source reports a target
	// unknown to the Switch.
	LogMsgSwitchUnknownTarget = "source reports an unknown target"
	// LogMsgSwitchActivateFailed is logged when a target fails to activate.
	LogMsgSwitchActivateFailed = "failed to activate a target"
	// LogMsgSwitchDrainTimeout is logged when in-flight calls of a target
	// are not finished within DrainTimeout: the target is parked after its
	// last release.
	LogMsgSwitchDrainTimeout = "in-flight calls are not finished in time"
	// LogMsgSwitchDeactivateFailed is logged when a target fails to park;
	// the Switch retries later.
	LogMsgSwitchDeactivateFailed = "failed to deactivate a target"

	// LogMsgFailoverPassive is logged when a FailoverSource finds the
	// active cluster passive and moves away from it.
	LogMsgFailoverPassive = "active cluster is passive"
	// LogMsgFailoverNoTarget is logged when a FailoverSource finds every
	// cluster passive: none is active until FailoverOpts.RetryAfter passes.
	LogMsgFailoverNoTarget = "no cluster can be active"
)

// Keys of the attributes of the pool and switch logs.
const (
	// LogKeyInstance is the instance name. It equals pool.LogKeyInstance of
	// the v3 pool.
	LogKeyInstance = logging.KeyInstance
	// LogKeyAddress is the address of the last connection to the instance.
	// It equals tarantool.LogKeyAddress.
	LogKeyAddress = logging.KeyAddress
	// LogKeyError is the error. It equals tarantool.LogKeyError.
	LogKeyError = logging.KeyError
	// LogKeyRole is the instance role.
	LogKeyRole = "role"
	// LogKeyOldRole is the previous instance role.
	LogKeyOldRole = "old_role"
	// LogKeyFailures is the number of consecutive failed attempts.
	LogKeyFailures = "failures"
	// LogKeyDowntime is how long the instance was unavailable.
	LogKeyDowntime = "downtime"
	// LogKeyFencedFor is how long the instance stays fenced.
	LogKeyFencedFor = "fenced_for"
	// LogKeyMasters are the names of the ready masters.
	LogKeyMasters = "masters"
	// LogKeyPolicy is the multiple masters policy.
	LogKeyPolicy = "policy"
	// LogKeyGraceful reports whether connections are closed gracefully.
	LogKeyGraceful = "graceful"
	// LogKeyKey is the key of a watcher.
	LogKeyKey = "key"
	// LogKeyTarget is the name of a Switch target.
	LogKeyTarget = "target"
	// LogKeyFenced is the number of fenced instances.
	LogKeyFenced = "fenced"
	// LogKeyReady is the number of ready instances.
	LogKeyReady = "ready"
)

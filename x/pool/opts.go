package pool

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/tarantool/go-tarantool/v3"
)

const (
	defaultCheckInterval  = time.Second
	defaultCheckTimeout   = time.Second
	defaultConnectTimeout = 5 * time.Second
	defaultBackoffMin     = 100 * time.Millisecond
	defaultBackoffMax     = time.Second
	defaultFenceMin       = time.Second
	defaultFenceMax       = 30 * time.Second
)

// MultiMasterPolicy defines the behavior when the pool sees more than one
// ready master.
type MultiMasterPolicy uint8

const (
	// MultiMasterAllow sends write requests to any of the masters.
	MultiMasterAllow MultiMasterPolicy = iota
	// MultiMasterReject fails write routes with ErrMultipleMasters until
	// only one master remains.
	MultiMasterReject
)

// String returns a policy name.
func (m MultiMasterPolicy) String() string {
	switch m {
	case MultiMasterAllow:
		return "allow"
	case MultiMasterReject:
		return "reject"
	default:
		return fmt.Sprintf("MultiMasterPolicy(%d)", uint8(m))
	}
}

// Opts configures a pool.
type Opts[M any] struct {
	// Balancer selects instances for requests. RoundRobin by default.
	Balancer Balancer[M]
	// Monitor watches every connected instance and reports its role and
	// whether it is fenced. DetectorMonitor with Detector, CheckInterval and
	// CheckTimeout by default. Fence, if set, works on top of it.
	Monitor Monitor
	// Detector detects instance roles for the default monitor.
	// BoxStatusDetector by default. It must not be set together with
	// Monitor.
	Detector RoleDetector
	// CheckInterval is the interval between checks of a ready instance by
	// the default monitor, and between checks of the connection by the
	// pool. One second by default.
	CheckInterval time.Duration
	// CheckTimeout limits a single check of the default monitor and a
	// probe of Fence. One second by default.
	CheckTimeout time.Duration
	// ConnectTimeout limits a single connection attempt: dialing, the
	// greeting, authentication, protocol negotiation and the schema
	// loading. Five seconds by default.
	ConnectTimeout time.Duration
	// Reconnect computes a pause before the next connection attempt.
	// ExponentialBackoff from 100ms to 1s by default: the limit equals the
	// default CheckInterval, so a restarted instance is back as soon as a
	// periodic check would see it, whatever the length of the outage.
	Reconnect Backoff
	// MultipleMasters defines the behavior with more than one ready master.
	MultipleMasters MultiMasterPolicy
	// OnConnect is called for every new connection before it receives
	// requests. An error rejects the connection; the pool retries later.
	OnConnect func(ctx context.Context, name string, conn *tarantool.Connection) error
	// Fence excludes from routing the instances that are connected but
	// reject requests, for example an instance of a passive cluster or one
	// that has lost its coordinator. Off by default.
	Fence FenceOpts
	// Logger receives pool logs. Logs are discarded by default. It is also
	// passed to connections of instances without tarantool.Opts.Logger.
	Logger *slog.Logger
}

func (o Opts[M]) withDefaults() Opts[M] {
	if o.Balancer == nil {
		o.Balancer = RoundRobin[M]()
	}
	if o.CheckInterval <= 0 {
		o.CheckInterval = defaultCheckInterval
	}
	if o.CheckTimeout <= 0 {
		o.CheckTimeout = defaultCheckTimeout
	}
	if o.Monitor == nil {
		if o.Detector == nil {
			o.Detector = BoxStatusDetector{}
		}
		o.Monitor = DetectorMonitor{
			Detector: o.Detector,
			Interval: o.CheckInterval,
			Timeout:  o.CheckTimeout,
		}
	}
	if o.ConnectTimeout <= 0 {
		o.ConnectTimeout = defaultConnectTimeout
	}
	if o.Reconnect == nil {
		o.Reconnect = ExponentialBackoff{Min: defaultBackoffMin, Max: defaultBackoffMax}
	}
	if o.Fence.IsFenced != nil {
		if o.Fence.Backoff == nil {
			o.Fence.Backoff = ExponentialBackoff{Min: defaultFenceMin, Max: defaultFenceMax}
		}
		o.Monitor = &fenceMonitor{inner: o.Monitor, opts: o.Fence, timeout: o.CheckTimeout}
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	} else {
		o.Logger = o.Logger.WithGroup("tarantool.xpool")
	}
	return o
}

// FenceOpts configures fencing: the pool watches the errors of requests and
// excludes an instance from routing while it rejects them, so requests go
// to other instances without a reconnection.
//
// An instance is fenced by the first request that fails with an error of
// IsFenced, for the time of Backoff. Then it is probed by Probe, if set, or
// returns to routing, and the next request checks it again: each fencing in
// a row lasts longer, so an instance that keeps rejecting requests gets
// almost none of them. A request that succeeds resets the series.
//
// A fence lasts while the connection does: an instance that goes down or is
// parked is not fenced anymore when it connects again.
//
// Fencing works on top of Opts.Monitor: the instance is fenced if either
// the monitor or the errors fence it.
type FenceOpts struct {
	// IsFenced reports whether an error of a request means that the
	// instance does not serve requests now, for example the error of a
	// passive cluster. Fencing is off if it is nil.
	IsFenced func(err error) bool
	// Backoff computes how long an instance stays fenced after the fencing
	// with the 1-based number in a row. ExponentialBackoff from 1s to 30s
	// by default.
	Backoff Backoff
	// Probe checks a fenced instance when its fence expires, so requests do
	// not have to. An error of IsFenced extends the fence; any other result
	// returns the instance to routing. Probe is limited by CheckTimeout. If
	// it is nil, the instance returns to routing without a check.
	Probe func(ctx context.Context, conn *tarantool.Connection) error
}

// Backoff computes pauses between connection attempts.
type Backoff interface {
	// Next returns a pause after the failure with the 1-based number.
	Next(failure int) time.Duration
}

// ExponentialBackoff doubles the pause after every failure.
type ExponentialBackoff struct {
	// Min is the pause after the first failure.
	Min time.Duration
	// Max limits the pause.
	Max time.Duration
}

// Next returns Min * 2^(failure-1), limited by Max.
func (b ExponentialBackoff) Next(failure int) time.Duration {
	if failure < 1 {
		failure = 1
	}
	d := float64(b.Min) * math.Pow(2, float64(failure-1))
	if b.Max > 0 && d > float64(b.Max) {
		return b.Max
	}
	return time.Duration(d)
}

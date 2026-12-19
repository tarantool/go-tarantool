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
	// Detector detects instance roles. BoxStatusDetector by default.
	Detector RoleDetector
	// CheckInterval is the interval between role checks of a ready
	// instance. One second by default.
	CheckInterval time.Duration
	// CheckTimeout limits a single role check. One second by default.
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
	// Logger receives pool logs. Logs are discarded by default. It is also
	// passed to connections of instances without tarantool.Opts.Logger.
	Logger *slog.Logger
}

func (o Opts[M]) withDefaults() Opts[M] {
	if o.Balancer == nil {
		o.Balancer = RoundRobin[M]()
	}
	if o.Detector == nil {
		o.Detector = BoxStatusDetector{}
	}
	if o.CheckInterval <= 0 {
		o.CheckInterval = defaultCheckInterval
	}
	if o.CheckTimeout <= 0 {
		o.CheckTimeout = defaultCheckTimeout
	}
	if o.ConnectTimeout <= 0 {
		o.ConnectTimeout = defaultConnectTimeout
	}
	if o.Reconnect == nil {
		o.Reconnect = ExponentialBackoff{Min: defaultBackoffMin, Max: defaultBackoffMax}
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	} else {
		o.Logger = o.Logger.WithGroup("tarantool.xpool")
	}
	return o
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

package testcluster

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// pollInterval is a delay between checks of conditions.
const pollInterval = 20 * time.Millisecond

// crashGrace is the time to wait for the exit of the other instances after
// a crash. The first one is often only a consequence: an instance that joins
// a dying leader may exit earlier than the leader.
const crashGrace = time.Second

// Wait waits until all the conditions are met at once. Without conditions it
// waits for the default readiness, see Start, of all the running instances: it
// tells that the cluster has recovered after a failure.
//
// It fails when ctx is done. The error has the last reason and the end of the
// logs of all the instances. It also fails, without waiting for ctx, if the
// cluster is closed or if an instance exits and the test has not stopped or
// killed it. In the latter case the error has the logs too. An instance that
// has already been restarted by the test is not an exception.
//
// The ready-made conditions skip the instances that are stopped or paused by
// the test.
func (c *Cluster) Wait(ctx context.Context, conds ...Condition) error {
	if !c.started.Load() || c.closed.Load() {
		return errors.New("failed to wait: the cluster is not running")
	}

	if len(conds) == 0 {
		conds = []Condition{healthy}
	}

	if err := c.wait(ctx, c.instances, conds...); err != nil {
		err = fmt.Errorf("failed to wait: %w", err)
		c.fail("wait_failed", err)
		return c.withLogs(err)
	}

	return nil
}

// permanentError is an error of a condition that can't be met later.
type permanentError struct {
	err error
}

func (e *permanentError) Error() string {
	return e.err.Error()
}

func (e *permanentError) Unwrap() error {
	return e.err
}

var errClosed = &permanentError{errors.New("the cluster has been closed")}

// crashError is an error of a wait about the instances that have exited on
// their own.
type crashError struct {
	error
}

// Unwrap returns the errors of the instances.
func (e *crashError) Unwrap() error {
	return e.error
}

// waitState is what conditions remember during one wait.
type waitState struct {
	mu sync.Mutex
	// targets are the vclocks to reach by the name of a replicaset.
	targets map[string]vclock
}

type waitStateKey struct{}

// wait polls the conditions. It fails at once if one of the watched instances
// exits on its own or if the cluster is closed. The error has no logs.
func (c *Cluster) wait(ctx context.Context, watched []*Instance, conds ...Condition) error {
	pollCtx, cancel := context.WithCancel(context.WithValue(ctx, waitStateKey{},
		&waitState{targets: map[string]vclock{}}))
	defer cancel()

	// A crash can be handled by another goroutine before it is noticed here.
	handled := make([]int, len(watched))
	for idx, i := range watched {
		handled[idx] = i.handledCrashes()
	}
	isInterrupted := func() bool {
		return c.closed.Load() || crashesAfter(watched, handled) != nil
	}

	// A condition may be blocked by a request to another instance.
	go func() {
		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()

		for !isInterrupted() {
			select {
			case <-pollCtx.Done():
				return
			case <-ticker.C:
			}
		}
		cancel()
	}()

	var last error

	for {
		err := c.check(pollCtx, conds)

		// It goes after the check, since a condition may be met without the
		// instance that has exited.
		if isInterrupted() {
			waitExits(ctx, watched)

			if crash := crashesAfter(watched, handled); crash != nil {
				return &crashError{crash}
			}
			return errClosed
		}
		if err == nil {
			return nil
		}

		var permanent *permanentError
		if errors.As(err, &permanent) {
			return err
		}

		if ctx.Err() == nil {
			last = err

			select {
			case <-ctx.Done():
			case <-time.After(pollInterval):
				continue
			}
		}

		return deadlineError(ctx, err, last)
	}
}

// check returns an error of the first condition that is not met.
func (c *Cluster) check(ctx context.Context, conds []Condition) error {
	for _, cond := range conds {
		if err := cond(ctx, c); err != nil {
			return err
		}
	}

	return nil
}

// deadlineError describes a wait interrupted by ctx. The last check could be
// interrupted too, then the previous one tells more.
func deadlineError(ctx context.Context, err, previous error) error {
	if previous == nil || previous.Error() == err.Error() {
		return fmt.Errorf("%w, the last reason: %w", ctx.Err(), err)
	}

	return fmt.Errorf("%w, the last reason: %w\nThe next check was interrupted: %w",
		ctx.Err(), previous, err)
}

// crashesAfter returns an error about the instances that have exited on their
// own, except for the crashes that were already handled.
func crashesAfter(instances []*Instance, handled []int) error {
	var errs []error
	for idx, i := range instances {
		if crash := i.crashAfter(handled[idx]); crash != nil {
			errs = append(errs, crash)
		}
	}

	return errors.Join(errs...)
}

// waitExits gives the instances a short time to exit.
func waitExits(ctx context.Context, instances []*Instance) {
	ctx, cancel := context.WithTimeout(ctx, crashGrace)
	defer cancel()

	for _, i := range instances {
		i.mu.Lock()
		proc := i.proc
		i.mu.Unlock()

		if proc == nil {
			continue
		}

		select {
		case <-proc.Done():
		case <-ctx.Done():
			return
		}
	}
}

// withLogs adds the ends of the logs of all the instances to an error. They are
// useless for an error that is not about a state of the cluster.
func (c *Cluster) withLogs(err error) error {
	var permanent *permanentError
	if errors.As(err, &permanent) {
		return err
	}

	var logs strings.Builder
	for _, i := range c.instances {
		if i.hasStarted() {
			logs.WriteString(i.logSection())
		}
	}

	return fmt.Errorf("%w%s", err, logs.String())
}

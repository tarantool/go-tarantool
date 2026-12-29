package testcluster

import (
	"context"
	"errors"
	"runtime"
)

// TB is a subset of testing.TB. It is satisfied by *testing.T and *testing.B
// and can be implemented by other test frameworks.
type TB interface {
	// Helper marks the calling function as a test helper function.
	Helper()
	// Name returns the name of the test.
	Name() string
	// Failed reports whether the test has failed.
	Failed() bool
	// Cleanup registers a function to be called when the test completes.
	Cleanup(f func())
	// Logf records a message in the log of the test.
	Logf(format string, args ...any)
	// Errorf marks the test as failed and continues its execution.
	Errorf(format string, args ...any)
	// Fatalf marks the test as failed and stops its execution.
	Fatalf(format string, args ...any)
	// Skipf marks the test as skipped and stops its execution.
	Skipf(format string, args ...any)
}

// Run starts a cluster and returns it when it is ready. It stops the test if
// the cluster can't be started, and skips it if a requirement is not met.
//
// The cluster is closed when the test completes. The files of the cluster are
// deleted if the test has passed. If it has failed or panicked, they are kept.
// The path to them is logged at the start and, if they are kept, at the end.
//
// The test fails if an instance has exited on its own, or has not reacted to
// SIGTERM at the end: a crash of Tarantool can't be missed. A test that crashes
// an instance on purpose has to call Instance.Restart, Stop or Kill after that,
// even though the instance does not run: it tells that the exit is expected.
func Run(t TB, spec Spec) *Cluster {
	t.Helper()

	if spec.Name == "" {
		spec.Name = t.Name()
	}

	c, err := New(spec)
	if errors.Is(err, ErrRequirement) {
		t.Skipf("testcluster: %s", err)
		return nil
	}
	if err != nil {
		t.Fatalf("testcluster: %s", err)
		return nil
	}

	c.logf = func(format string, args ...any) {
		t.Helper()
		t.Logf("testcluster: "+format, args...)
	}

	// It is registered before the start, which can panic in the code of
	// the user.
	t.Cleanup(func() {
		t.Helper()

		err := c.close(closeOptions{keep: t.Failed() || isPanicking(), keepUnclean: true})
		switch {
		case c.stopErr != nil:
			t.Errorf("testcluster: %s", err)
		case err != nil:
			t.Logf("testcluster: %s", err)
		}
		if c.kept {
			t.Logf("testcluster: the files of the cluster are kept in %s", c.Dir())
		}
	})

	// It is for a timeout of go test: the cleanup is not called then.
	t.Logf("testcluster: the files of the cluster are in %s", c.Dir())

	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("testcluster: %s", err)
		return nil
	}

	return c
}

// isPanicking tells whether the current function is called because of a panic.
// If a test has no subtests, the testing package calls the cleanups before it
// marks the panicked test as failed. A deferred function runs on top of the
// stack of the panic. It is not so for runtime.Goexit, which is called by
// FailNow and SkipNow.
func isPanicking() bool {
	pcs := make([]uintptr, 64)

	for skip := 0; ; skip += len(pcs) {
		n := runtime.Callers(skip, pcs)
		if n == 0 {
			return false
		}

		frames := runtime.CallersFrames(pcs[:n])
		for more := true; more; {
			var frame runtime.Frame
			frame, more = frames.Next()
			if frame.Function == "runtime.gopanic" {
				return true
			}
		}
	}
}

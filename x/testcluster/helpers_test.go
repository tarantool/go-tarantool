package testcluster_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/testcluster"
)

// waitTimeout is not reached in a passed test. It is less than the default
// StartTimeout.
const waitTimeout = 40 * time.Second

func testContext(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	t.Cleanup(cancel)

	return ctx
}

// replicaset returns a specification of a replicaset.
func replicaset(name string, instances ...string) testcluster.Replicaset {
	rs := testcluster.Replicaset{Name: name}
	for _, instance := range instances {
		rs.Instances = append(rs.Instances, testcluster.InstanceSpec{Name: instance})
	}

	return rs
}

// anyVersion makes a specification valid for both backends.
func anyVersion(spec testcluster.Spec) testcluster.Spec {
	if spec.Config == nil {
		spec.Config = map[string]any{}
	}
	if spec.BoxCfg == nil {
		spec.BoxCfg = map[string]any{}
	}

	return spec
}

// hasConfig tells whether the tested Tarantool has a declarative
// configuration.
var hasConfig = sync.OnceValues(func() (bool, error) {
	c, err := testcluster.New(testcluster.Spec{
		Name:        "hasConfig",
		Replicasets: []testcluster.Replicaset{replicaset("r", "a")},
		Require:     []testcluster.Requirement{testcluster.MinVersion(3, 0)},
	})
	if errors.Is(err, testcluster.ErrRequirement) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	return true, c.Close()
})

// forEachBackend runs a test with all the backends that Tarantool supports.
func forEachBackend(t *testing.T, test func(t *testing.T, backend testcluster.Backend)) {
	t.Helper()

	supported, err := hasConfig()
	require.NoError(t, err)

	backends := []testcluster.Backend{testcluster.BackendScript}
	if supported {
		backends = append(backends, testcluster.BackendConfig)
	}

	for _, backend := range backends {
		t.Run(backend.String(), func(t *testing.T) {
			t.Parallel()
			test(t, backend)
		})
	}
}

// writeApp creates a directory with an application.
func writeApp(t *testing.T, files map[string]string) testcluster.App {
	t.Helper()

	dir := t.TempDir()
	for name, content := range files {
		path := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}

	return testcluster.Dir(dir)
}

// removeFiles deletes the files that a cluster has kept, with the directories
// of its test.
func removeFiles(t *testing.T, dir string) {
	t.Helper()

	require.NoError(t, os.RemoveAll(dir))
	for filepath.Base(filepath.Dir(dir)) != "testcluster" {
		dir = filepath.Dir(dir)
		if err := os.Remove(dir); err != nil {
			return // Another test uses it.
		}
	}
}

// fakeTB records what Run does with a test.
type fakeTB struct {
	name     string
	logs     []string
	errors   []string
	failure  string
	skip     string
	cleanups []func()
}

var _ testcluster.TB = (*fakeTB)(nil)

func (f *fakeTB) Helper() {}

func (f *fakeTB) Name() string { return f.name }

func (f *fakeTB) Failed() bool { return f.failure != "" || len(f.errors) > 0 }

func (f *fakeTB) Cleanup(cleanup func()) { f.cleanups = append(f.cleanups, cleanup) }

func (f *fakeTB) Logf(format string, args ...any) {
	f.logs = append(f.logs, fmt.Sprintf(format, args...))
}

func (f *fakeTB) Errorf(format string, args ...any) {
	f.errors = append(f.errors, fmt.Sprintf(format, args...))
}

func (f *fakeTB) Fatalf(format string, args ...any) {
	f.failure = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

func (f *fakeTB) Skipf(format string, args ...any) {
	f.skip = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// run runs a test and then its cleanups, as the testing package does.
func (f *fakeTB) run(test func(t testcluster.TB)) {
	call := func(fn func()) {
		done := make(chan struct{})
		go func() {
			defer close(done)
			fn()
		}()
		<-done
	}

	call(func() { test(f) })
	for _, cleanup := range slices.Backward(f.cleanups) {
		call(cleanup)
	}
}

package testcluster_test

import (
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/tarantool/go-tarantool/v3/x/testcluster"
)

// TestMain skips everything on Tarantool that is too old. Most of the tests
// need a working cluster, and an example is not able to skip itself.
func TestMain(m *testing.M) {
	c, err := testcluster.New(testcluster.Spec{
		Name:        "TestMain",
		Replicasets: []testcluster.Replicaset{replicaset("r", "a")},
	})
	if errors.Is(err, testcluster.ErrRequirement) {
		_, _ = fmt.Fprintln(os.Stderr, "The tests are skipped:", err)
		os.Exit(0)
	}
	if err == nil {
		err = c.Close()
	}
	if err != nil {
		// The tests give the details.
		_, _ = fmt.Fprintln(os.Stderr, err)
	}

	os.Exit(m.Run())
}

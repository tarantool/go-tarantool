// Package testcluster starts a real Tarantool cluster for Go tests.
//
// Experimental: the package is a prototype of a cluster harness planned for
// the test helpers of go-tarantool. Its API may change or be removed in any
// release without notice. Do not use it in production code.
//
// Compared with the github.com/tarantool/go-tarantool/v3/test_helpers package,
// it:
//
//   - starts all the instances of a replicaset at the same time, as the first
//     start of a replicaset requires;
//   - waits until the instances are configured, the init script has finished
//     and the replication works, not only for an answer to a ping;
//   - stops, kills, pauses and restarts instances, and a restart keeps the
//     data;
//   - fails at once with an exit status and a log if an instance dies, and
//     does not let a test pass if the test has not handled that;
//   - keeps logs, snapshots and xlogs of a failed test;
//   - changes the leader and the options of a running cluster;
//   - installs Lua modules with tt v3 if it is needed, see [Package], and
//     chooses them by the version of Tarantool, see [Modules];
//   - uses unix sockets, so there are no conflicts of ports.
//
// One [Spec] works on Tarantool 2.11 and on Tarantool 3.x, see [Backend].
//
// # Files
//
// The files of a cluster are in <root>/<package>/<test>. The root is the
// TNT_TEST_ARTIFACTS environment variable or a directory for temporary files.
// Set an absolute path: go test runs the tests of every package in the directory
// of the package, so a relative path means several roots for go test ./...
//
// The cluster works there from the very beginning, so the files survive a
// panic and a timeout of go test. The directory has the configuration, and
// a directory with a log, snapshots, xlogs and vinyl files per instance, see
// [Instance.Paths]. [Run] removes it if the test has passed.
// Otherwise, it also has summary.md with the errors and the ends of the logs,
// events.jsonl with the history, and state.json of every instance that was able
// to answer. Only the first 20 clusters of a test binary keep their data.
//
// The directory of another cluster is never reused. If the name is taken, for
// example by the files of a previous run or by the second cluster of the test,
// then the name gets a numeric suffix: TestClient-2. [Run] logs the real path
// at the start, so it is in the output of go test -v even after a timeout.
//
// Unix sockets are in a separate directory tc-* for temporary files, since a
// path to a socket must be short. It is always removed, except for a timeout or
// another termination of the test binary: then it is safe to delete it.
//
// # Environment
//
// The TARANTOOL_BIN environment variable is a path to Tarantool. It is
// "tarantool" from PATH by default.
//
// The TNT_TEST_TT environment variable tells whether [Package] may call tt.
//
// Instances inherit the environment, except for the TT_* variables: they would
// override the configuration of the cluster.
//
// # Platforms
//
// The package compiles on all systems, but Tarantool runs only on Unix ones.
// On Linux the instances die together with the test binary. On other systems
// they may outlive a crashed one.
package testcluster

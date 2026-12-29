package testcluster_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/testcluster"
)

type loggedEvent struct {
	Time     string   `json:"time"`
	Event    string   `json:"event"`
	Instance string   `json:"instance"`
	PID      int      `json:"pid"`
	Status   string   `json:"status"`
	Error    string   `json:"error"`
	Details  []string `json:"details"`
}

type instanceStatus struct {
	Status string `json:"status"`
}

func readEvents(t *testing.T, c *testcluster.Cluster) []loggedEvent {
	t.Helper()

	file, err := os.Open(filepath.Join(c.Dir(), "events.jsonl"))
	require.NoError(t, err)
	defer func() { _ = file.Close() }()

	var res []loggedEvent
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var e loggedEvent
		require.NoError(t, json.Unmarshal(scanner.Bytes(), &e), scanner.Text())
		require.NotEmpty(t, e.Time)
		res = append(res, e)
	}
	require.NoError(t, scanner.Err())

	return res
}

// TestReport checks what is left after a failed test.
func TestReport(t *testing.T) {
	t.Parallel()

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()

		var c *testcluster.Cluster

		tb := &fakeTB{name: t.Name()}
		tb.run(func(tb testcluster.TB) {
			spec := anyVersion(testcluster.Spec{
				Replicasets: []testcluster.Replicaset{
					replicaset("r1", "a", "b"), replicaset("r2", "c", "d", "e"),
				},
				Backend: backend,
			})
			c = testcluster.Run(tb, spec)

			ctx := testContext(t)
			require.NoError(t, c.Instance("b").Restart(ctx))
			require.NoError(t, c.Instance("d").Pause())
			require.NoError(t, c.Instance("e").Kill())
			require.NoError(t, c.Update(ctx, testcluster.SetLeader("r1", "b")))
			_, err := c.Instance("a").Eval(ctx, "require('log').info('```` in the log')")
			require.NoError(t, err)
			require.Error(t, c.Wait(ctx, testcluster.LeaderIs("r2", "x")))
			tb.Fatalf("The test has failed.")
		})
		require.NotNil(t, c)
		defer removeFiles(t, c.Dir())
		require.Empty(t, tb.errors)
		require.Equal(t, "The test has failed.", tb.failure)

		type short struct{ event, instance string }
		var events []short
		for _, e := range readEvents(t, c) {
			switch e.Event {
			case "exit":
				require.NotZero(t, e.PID)
				require.NotEmpty(t, e.Status)
			case "wait_failed":
				require.Contains(t, e.Error, `unknown instance "x"`)
			case "update":
				require.Equal(t, []string{`SetLeader("r1", "b")`}, e.Details)
			}
			events = append(events, short{e.Event, e.Instance})
		}
		require.Equal(t, []short{
			{"create", ""}, {"start", "a"}, {"start", "b"}, {"start", "c"}, {"start", "d"},
			{"start", "e"}, {"ready", ""},
			{"stop", "b"}, {"exit", "b"}, {"start", "b"}, {"ready", "b"},
			{"pause", "d"}, {"kill", "e"}, {"exit", "e"},
			{"update", ""}, {"updated", ""}, {"wait_failed", ""},
		}, events[:17])
		require.Equal(t, short{"close", ""}, events[len(events)-1])

		// The paused and the stopped ones can't answer.
		for name, exists := range map[string]bool{
			"a": true, "b": true, "c": true, "d": false, "e": false,
		} {
			path := filepath.Join(c.Instance(name).Paths().Dir, "state.json")
			if !exists {
				require.NoFileExists(t, path)
				continue
			}

			data, err := os.ReadFile(path)
			require.NoError(t, err)
			var state struct {
				Box    instanceStatus            `json:"boxInfo"`
				Fibers map[string]map[string]any `json:"fiberInfo"`
				Config *instanceStatus           `json:"configInfo"`
			}
			require.NoError(t, json.Unmarshal(data, &state))
			require.Equal(t, "running", state.Box.Status)
			require.NotEmpty(t, state.Fibers)
			require.Equal(t, backend == testcluster.BackendConfig, state.Config != nil)
		}

		data, err := os.ReadFile(filepath.Join(c.Dir(), "summary.md"))
		require.NoError(t, err)
		summary := string(data)
		require.Contains(t, summary, "# "+tb.name+"\n")
		require.Regexp(t, `\| a \| r1 \| Tarantool \S+ \| running \|`, summary)
		require.Regexp(t, `\| d \| r2 \| Tarantool \S+ \| paused \|`, summary)
		require.Regexp(t, `\| e \| r2 \| Tarantool \S+ \| stopped \|`, summary)
		require.Contains(t, summary, `unknown instance "x"`)
		require.Contains(t, summary, "### e\n")
		require.Contains(t, summary, "`````text", "The fence is longer than the one in the log.")
	})
}

// TestReport_start checks what is left after a failed start.
func TestReport_start(t *testing.T) {
	t.Parallel()

	spec := oneNode()
	spec.Name = t.Name()
	spec.App = writeApp(t, map[string]string{"init.lua": `error('Something is wrong.')`})
	spec.Init = "init.lua"

	c, err := testcluster.New(spec)
	require.NoError(t, err)
	defer removeFiles(t, c.Dir())
	require.Error(t, c.Start(testContext(t)))
	require.NoError(t, c.Close())

	data, err := os.ReadFile(filepath.Join(c.Dir(), "summary.md"))
	require.NoError(t, err)
	require.Regexp(t, `\| a \| r \| .* \| exited on its own: exit status 1 \|`, string(data))
	require.Contains(t, string(data), "failed to start the cluster")
	require.Contains(t, string(data), "Something is wrong.")
}

// TestReport_state checks that the states are saved when the other instances
// are the reason of the failure.
func TestReport_state(t *testing.T) {
	t.Parallel()

	spec := anyVersion(testcluster.Spec{
		Replicasets: []testcluster.Replicaset{replicaset("r1", "a"), replicaset("r2", "b")},
	})
	requireState := func(t *testing.T, i *testcluster.Instance, exists bool) {
		t.Helper()
		_, err := os.Stat(filepath.Join(i.Paths().Dir, "state.json"))
		require.Equal(t, exists, err == nil, "instance %s: %v", i.Name(), err)
	}

	t.Run("start", func(t *testing.T) {
		t.Parallel()

		spec := spec
		spec.Name = t.Name()
		ctx, cancel := context.WithCancel(testContext(t))
		spec.Ready = []testcluster.Condition{func(context.Context, *testcluster.Cluster) error {
			cancel()
			return errors.New("never ready")
		}}
		c, err := testcluster.New(spec)
		require.NoError(t, err)
		defer removeFiles(t, c.Dir())
		require.ErrorContains(t, c.Start(ctx), "never ready")
		require.NoError(t, c.Close())
		requireState(t, c.Instance("a"), true)
		requireState(t, c.Instance("b"), true)
	})

	t.Run("crash", func(t *testing.T) {
		t.Parallel()

		var c *testcluster.Cluster
		tb := &fakeTB{name: t.Name()}
		tb.run(func(tb testcluster.TB) {
			c = testcluster.Run(tb, spec)
			ctx := testContext(t)
			crash(ctx, c.Instance("a"))
			require.Eventually(t, func() bool {
				_, err := c.Instance("a").Eval(ctx, "return 1")
				return err != nil && strings.Contains(err.Error(), "exit status 3")
			}, waitTimeout, 10*time.Millisecond)
		})
		require.NotNil(t, c)
		defer removeFiles(t, c.Dir())
		require.Len(t, tb.errors, 1)
		requireState(t, c.Instance("a"), false)
		requireState(t, c.Instance("b"), true)
	})
}

// TestReport_limit checks that the data of many failed tests are not kept. It
// is not parallel, since the limit is common.
func TestReport_limit(t *testing.T) {
	defer testcluster.ExhaustKeptData()()

	spec := oneNode()
	spec.Name = t.Name()
	c, err := testcluster.New(spec)
	require.NoError(t, err)
	defer removeFiles(t, c.Dir())
	require.NoError(t, c.Start(testContext(t)))
	require.NoError(t, c.Close(testcluster.KeepIf(true)))

	paths := c.Instance("a").Paths()
	require.FileExists(t, paths.Log)
	require.FileExists(t, filepath.Join(paths.Dir, "state.json"))
	require.NoDirExists(t, paths.Snap)
	require.NoDirExists(t, paths.WAL)
	data, err := os.ReadFile(filepath.Join(c.Dir(), "summary.md"))
	require.NoError(t, err)
	require.Contains(t, string(data), "xlogs and vinyl files are deleted")
}

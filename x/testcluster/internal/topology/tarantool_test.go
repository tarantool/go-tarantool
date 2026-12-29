package topology_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
)

const startTimeout = 30 * time.Second

var versionRe = regexp.MustCompile(`^Tarantool (Enterprise )?3\.`)

// tarantoolPath returns a path to Tarantool 3.x or skips the test.
func tarantoolPath(t *testing.T) string {
	t.Helper()

	name := os.Getenv("TARANTOOL_BIN")
	if name == "" {
		name = "tarantool"
	}

	path, err := exec.LookPath(name)
	if err != nil {
		t.Skipf("Tarantool is not found: %s", err)
	}

	out, err := exec.Command(path, "--version").Output()
	if err != nil {
		t.Skipf("Failed to get the version of %s: %s", path, err)
	}
	if !versionRe.Match(out) {
		version, _, _ := strings.Cut(string(out), "\n")
		t.Skipf("Tarantool 3.x is required, got %q", version)
	}

	path, err = filepath.Abs(path)
	require.NoError(t, err)

	return path
}

// startInstance starts an instance. Its output goes to the log file from
// InstancePaths, as in a real cluster.
func startInstance(t *testing.T, bin, config, name string, paths topology.Paths) {
	t.Helper()

	require.NoError(t, os.MkdirAll(paths.Dir, 0o755))
	log, err := os.Create(paths.Log)
	require.NoError(t, err)

	// Stdin is the null device by default.
	cmd := exec.Command(bin, "--name", name, "--config", config)
	cmd.Dir = filepath.Dir(config)
	cmd.Stdout = log
	cmd.Stderr = log
	for _, env := range os.Environ() {
		if !strings.HasPrefix(env, "TT_") {
			cmd.Env = append(cmd.Env, env)
		}
	}
	require.NoError(t, cmd.Start())

	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		killer := time.AfterFunc(5*time.Second, func() { _ = cmd.Process.Kill() })
		_ = cmd.Wait()
		killer.Stop()
		_ = log.Close()

		if t.Failed() {
			data, _ := os.ReadFile(paths.Log)
			t.Logf("Log of %s:\n%s", name, data)
		}
	})
}

// state is what an instance tells about itself.
type state struct {
	_msgpack struct{} `msgpack:",asArray"` //nolint:unused

	Name     string
	ReadOnly bool
	Ready    bool
	// Following is the number of upstreams in the state "follow".
	Following        int
	Snap, WAL, Vinyl string
	Level            string
}

const stateCode = `
local config = require('config')
local following = 0
for _, r in pairs(box.info.replication) do
    local status = r.upstream ~= nil and r.upstream.status
    following = following + (status == 'follow' and 1 or 0)
end
return {
    box.info.name, box.info.ro,
    box.info.status == 'running' and config:info().status == 'ready',
    following, config:get('snapshot.dir'), config:get('wal.dir'), config:get('vinyl.dir'),
    tostring(config:get('log.level')),
}`

func getState(ctx context.Context, p topology.Params, name string) (state, error) {
	conn, err := tarantool.Connect(ctx, tarantool.NetDialer{
		Address:  "unix://" + topology.InstancePaths(p, name).Socket,
		User:     p.User,
		Password: p.Password,
	}, tarantool.Opts{})
	if err != nil {
		return state{}, err
	}
	defer func() { _ = conn.Close() }()

	var res []state
	err = conn.Do(tarantool.NewEvalRequest(stateCode).Context(ctx)).GetTyped(&res)
	if err != nil {
		return state{}, err
	}
	if len(res) != 1 {
		return state{}, fmt.Errorf("unexpected response: %v", res)
	}

	return res[0], nil
}

func TestBuild_acceptedByTarantool(t *testing.T) {
	t.Parallel()

	bin := tarantoolPath(t)

	cases := []struct {
		name      string
		leader    string
		overrides object
		writable  []string
	}{
		{
			name:   "manual",
			leader: "b",
			overrides: object{
				"replication": object{"timeout": 0.5},
				"groups": object{"default": object{"replicasets": object{"r1": object{
					"instances": object{"a": object{"log": object{"level": "verbose"}}},
				}}}},
			},
			writable: []string{"b"},
		},
		{
			name:      "off",
			overrides: object{"replication": object{"failover": "off"}},
			writable:  []string{"a"},
		},
		{
			name:      "election",
			overrides: object{"replication": object{"failover": "election"}},
			writable:  []string{"a", "b"}, // Any of them.
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			// The path from t.TempDir is too long for a socket.
			sockets, err := os.MkdirTemp("", "tc-") //nolint:usetesting
			require.NoError(t, err)
			t.Cleanup(func() { _ = os.RemoveAll(sockets) })

			names := []string{"a", "b"}
			p := params(topology.Replicaset{Name: "r1", Instances: names, Leader: tc.leader})
			p.Dir = t.TempDir()
			p.SocketDir = sockets
			p.Overrides = tc.overrides

			data, err := topology.Build(p)
			require.NoError(t, err)
			config := filepath.Join(p.Dir, "config.yaml")
			require.NoError(t, os.WriteFile(config, data, 0o644))

			for _, name := range names {
				startInstance(t, bin, config, name, topology.InstancePaths(p, name))
			}

			ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
			defer cancel()

			states := map[string]state{}
			var writable []string
			for {
				var lastErr error
				writable = nil
				for _, name := range names {
					got, err := getState(ctx, p, name)
					switch {
					case err != nil:
						lastErr = err
					case !got.Ready || got.Following != len(names)-1:
						lastErr = fmt.Errorf("%s is not ready: %+v", name, got)
					case !got.ReadOnly:
						writable = append(writable, name)
					}
					states[name] = got
				}
				if lastErr == nil && len(writable) == 1 {
					break
				}

				select {
				case <-ctx.Done():
					require.FailNow(t, "The cluster is not ready.",
						"writable: %v, last error: %v", writable, lastErr)
				case <-time.After(50 * time.Millisecond):
				}
			}
			require.Subset(t, tc.writable, writable)

			for _, name := range names {
				paths := topology.InstancePaths(p, name)
				got := states[name]
				require.Equal(t, name, got.Name)
				require.Equal(t, paths.Snap, got.Snap)
				require.Equal(t, paths.WAL, got.WAL)
				require.Equal(t, paths.Vinyl, got.Vinyl)
				require.FileExists(t, filepath.Join(paths.Dir, "tarantool.pid"))

				snaps, err := filepath.Glob(filepath.Join(paths.Snap, "*.snap"))
				require.NoError(t, err)
				require.NotEmpty(t, snaps)
			}
			if tc.name == "manual" {
				require.Equal(t, "verbose", states["a"].Level)
				require.NotEqual(t, "verbose", states["b"].Level)
			}
		})
	}
}

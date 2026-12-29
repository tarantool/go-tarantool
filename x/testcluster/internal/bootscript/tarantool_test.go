package bootscript

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
)

const waitTimeout = 30 * time.Second

var versionRe = regexp.MustCompile(`^Tarantool (?:Enterprise )?(\d+)\.(\d+)`)

// tarantoolPath returns a path to Tarantool 2.11 or newer or skips the test.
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

	path, err = filepath.Abs(path)
	require.NoError(t, err)

	out, err := exec.Command(path, "--version").Output()
	if err != nil {
		t.Skipf("Failed to get the version of %s: %s", path, err)
	}

	match := versionRe.FindSubmatch(out)
	require.NotNil(t, match, "unexpected version: %s", out)

	major, err := strconv.Atoi(string(match[1]))
	require.NoError(t, err)
	minor, err := strconv.Atoi(string(match[2]))
	require.NoError(t, err)

	if major < 2 || major == 2 && minor < 11 {
		t.Skipf("Tarantool 2.11 or newer is required, got %s", match[0])
	}

	return path
}

// command returns a command that runs a script. Its stdin is the null device.
func command(ctx context.Context, bin, script string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, bin, script)

	for _, env := range os.Environ() {
		if !strings.HasPrefix(env, "TT_") {
			cmd.Env = append(cmd.Env, env)
		}
	}

	return cmd
}

// runScript runs a script that terminates itself and returns its stdout.
func runScript(t *testing.T, script []byte) (string, error) {
	t.Helper()

	bin := tarantoolPath(t)
	path := filepath.Join(t.TempDir(), "script.lua")
	require.NoError(t, os.WriteFile(path, script, 0o600))

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	out, err := command(ctx, bin, path).Output()

	return string(out), err
}

// cluster is a set of processes that are started with the scripts.
type cluster struct {
	t       *testing.T
	bin     string
	params  Params
	scripts map[string][]byte
	running map[string]*exec.Cmd
}

// newCluster prepares a cluster of one replicaset and starts nothing.
func newCluster(t *testing.T, instances ...string) *cluster {
	t.Helper()

	bin := tarantoolPath(t)

	// The path must be short because of the sockets, unlike t.TempDir().
	dir, err := os.MkdirTemp("", "b") //nolint:usetesting
	require.NoError(t, err)

	c := &cluster{
		t:   t,
		bin: bin,
		params: Params{
			Topology: topology.Params{
				Replicasets: []topology.Replicaset{{Name: "r", Instances: instances}},
				Dir:         filepath.Join(dir, `cluster "ы'`),
				SocketDir:   filepath.Join(dir, "s"),
				// All the special characters that are allowed.
				User:     "user" + uriSafe,
				Password: uriSafe + "password",
			},
		},
		running: map[string]*exec.Cmd{},
	}

	t.Cleanup(func() {
		c.stop(syscall.SIGKILL, instances...)

		if t.Failed() {
			for _, name := range instances {
				t.Logf("Log of %s:\n%s", name, c.log(name))
			}
		}

		_ = os.RemoveAll(dir)
	})

	require.NoError(t, os.Mkdir(c.params.Topology.Dir, 0o755))
	require.NoError(t, os.Mkdir(c.params.Topology.SocketDir, 0o755))

	return c
}

func (c *cluster) paths(name string) topology.Paths {
	return topology.InstancePaths(c.params.Topology, name)
}

func (c *cluster) log(name string) string {
	data, _ := os.ReadFile(c.paths(name).Log)
	return string(data)
}

// writeInit writes files of an application, the init script is init.lua.
func (c *cluster) writeInit(files map[string]string) {
	c.t.Helper()

	dir := filepath.Join(filepath.Dir(c.params.Topology.Dir), `app "ы'`)
	writeFiles(c.t, dir, files)
	c.params.Init = filepath.Join(dir, "init.lua")
}

func writeFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()

	for name, content := range files {
		path := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}
}

func (c *cluster) build() {
	c.t.Helper()

	scripts, err := Build(c.params)
	require.NoError(c.t, err)

	c.scripts = scripts
}

func (c *cluster) start(names ...string) {
	c.t.Helper()

	for _, name := range names {
		log := c.paths(name).Log
		require.NoError(c.t, os.MkdirAll(filepath.Dir(log), 0o755))

		script := filepath.Join(c.params.Topology.Dir, name+".lua")
		require.NoError(c.t, os.WriteFile(script, c.scripts[name], 0o600))

		out, err := os.OpenFile(log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		require.NoError(c.t, err)

		cmd := command(context.Background(), c.bin, script)
		cmd.Stdout = out
		cmd.Stderr = out
		require.NoError(c.t, cmd.Start())
		require.NoError(c.t, out.Close())

		c.running[name] = cmd
	}
}

// stop sends a signal to the instances and waits for them. Those that ignore
// the signal are killed.
func (c *cluster) stop(signal os.Signal, names ...string) {
	for _, name := range names {
		if cmd := c.running[name]; cmd != nil {
			_ = cmd.Process.Signal(signal)
		}
	}

	for _, name := range names {
		if c.running[name] != nil {
			c.wait(name)
		}
	}
}

// wait returns the exit code of an instance that terminates itself.
func (c *cluster) wait(name string) int {
	cmd := c.running[name]
	delete(c.running, name)

	killer := time.AfterFunc(waitTimeout, func() { _ = cmd.Process.Kill() })
	defer killer.Stop()

	_ = cmd.Wait()

	return cmd.ProcessState.ExitCode()
}

func (c *cluster) tryEval(name, code string) ([]any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	conn, err := tarantool.Connect(ctx, tarantool.NetDialer{
		Address:  "unix://" + c.paths(name).Socket,
		User:     c.params.Topology.User,
		Password: c.params.Topology.Password,
	}, tarantool.Opts{})
	if err != nil {
		return nil, err
	}

	defer func() { _ = conn.Close() }()

	return conn.Do(tarantool.NewEvalRequest(code).Context(ctx)).Get()
}

func (c *cluster) eval(name, code string) any {
	c.t.Helper()

	res, err := c.tryEval(name, code)
	require.NoError(c.t, err)
	require.Len(c.t, res, 1)

	return res[0]
}

// waitTrue waits until an expression is true on all the listed instances.
func (c *cluster) waitTrue(expr string, names ...string) {
	c.t.Helper()

	deadline := time.Now().Add(waitTimeout)

	for _, name := range names {
		for {
			res, err := c.tryEval(name, "return "+expr)
			if err == nil && len(res) == 1 && res[0] == true {
				break
			}

			if time.Now().After(deadline) {
				require.Failf(c.t, "timeout", "%s on %s: %v, %v", expr, name, res, err)
			}

			time.Sleep(50 * time.Millisecond)
		}
	}
}

// waitReady waits until the scripts are finished and the replication works.
func (c *cluster) waitReady(names ...string) {
	c.t.Helper()

	//nolint:dupword // Lua blocks end with "end".
	c.waitTrue(`(function()
		for _, r in pairs(box.info.replication) do
			if r.upstream ~= nil and r.upstream.status ~= 'follow' then
				return false
			end
		end
		return rawget(_G, '`+ReadyGlobal+`') == true and box.info.status == 'running'
	end)()`, names...)
}

// writable returns the names of the writable instances.
func (c *cluster) writable(names ...string) []string {
	c.t.Helper()

	var res []string

	for _, name := range names {
		if c.eval(name, "return box.info.ro") == false {
			res = append(res, name)
		}
	}

	return res
}

const initScript = `
assert(require('app_module') == 'app module')
assert(require('app_package') == 'app package')
assert(require('app_rock') == 'app rock')
assert(require('cluster_rock') == 'cluster rock')

if not box.info.ro then
    box.schema.space.create('test', {if_not_exists = true})
    box.space.test:create_index('pk', {if_not_exists = true})
end
rawset(_G, 'init_done', true)
`

func TestTarantool_bootstrapAndRestart(t *testing.T) {
	names := []string{"a", "b", "c"}
	c := newCluster(t, names...)
	c.params.Topology.Replicasets[0].Leader = "b"
	c.params.BoxCfg = map[string]any{
		"replication_timeout": 0.5,
		"wal_mode":            "write",
		"checkpoint_count":    nil,
	}
	c.writeInit(map[string]string{
		"init.lua":                               initScript,
		"app_module.lua":                         "return 'app module'",
		"app_package/init.lua":                   "return 'app package'",
		".rocks/share/tarantool/app_rock.lua":    "return 'app rock'",
		"rocks/share/tarantool/cluster_rock.lua": "return 'cluster rock'",
	})
	// The same as what the test cluster does: .rocks is a symbolic link.
	require.NoError(t, os.Symlink(filepath.Join(filepath.Dir(c.params.Init), "rocks"),
		filepath.Join(c.params.Topology.Dir, ".rocks")))
	c.build()

	c.start(names...)
	c.waitReady(names...)
	require.Equal(t, []string{"b"}, c.writable(names...))

	for _, name := range names {
		require.Equal(t, topology.InstanceUUID(name), c.eval(name, "return box.info.uuid"))
		require.Equal(t, topology.ReplicasetUUID("r"), c.eval(name,
			"return (box.info.replicaset or box.info.cluster).uuid"))
		require.EqualValues(t, 3, c.eval(name, "return box.info.replication[3].id"))
		require.Equal(t, true, c.eval(name, "return init_done"))
		require.Equal(t, true, c.eval(name, "return box.cfg.replication_timeout == 0.5"))

		require.DirExists(t, c.paths(name).Vinyl)
		require.Contains(t, c.log(name), "ready to accept requests")
	}

	c.eval("b", "return box.space.test:insert({1}) ~= nil")
	c.waitTrue("box.space.test:get(1) ~= nil", names...)

	for _, name := range names {
		for _, pattern := range []string{
			filepath.Join(c.paths(name).Snap, "*.snap"), filepath.Join(c.paths(name).WAL, "*.xlog"),
		} {
			files, err := filepath.Glob(pattern)
			require.NoError(t, err)
			require.NotEmpty(t, files, pattern)
		}
	}

	// One instance, the leader, while the others work. A killed instance
	// leaves its socket behind.
	c.stop(syscall.SIGKILL, "b")
	c.start("b")
	c.waitReady(names...)
	require.Equal(t, []string{"b"}, c.writable(names...))

	// The whole cluster with another leader.
	c.stop(syscall.SIGTERM, names...)
	c.params.Topology.Replicasets[0].Leader = "a"
	c.build()
	c.start(names...)
	c.waitReady(names...)
	require.Equal(t, []string{"a"}, c.writable(names...))

	c.eval("a", "return box.space.test:insert({2}) ~= nil")
	c.waitTrue("box.space.test:count() == 2", names...)
}

func TestTarantool_elections(t *testing.T) {
	for _, mode := range []string{electionCandidate, electionManual} {
		t.Run(mode, func(t *testing.T) {
			names := []string{"a", "b", "c"}
			c := newCluster(t, names...)
			c.params.BoxCfg = map[string]any{
				"election_mode":       mode,
				"replication_timeout": 0.3,
			}
			c.build()

			c.start(names...)
			c.waitReady(names...)
			require.Len(t, c.writable(names...), 1)

			// The user has been created by a single transaction of one instance.
			user := `box.space._user.index.name:get(box.session.user())`
			for _, name := range names {
				require.Equal(t, c.eval(names[0], "return "+user), c.eval(name, "return "+user))
				require.NotContains(t, c.log(name), "ER_TUPLE_FOUND")
				require.NotContains(t, c.log(name), "Duplicate key")
			}

			c.stop(syscall.SIGKILL, names...)
			c.start(names...)
			c.waitReady(names...)

			if mode == electionManual {
				require.Empty(t, c.writable(names...))
				c.eval("c", "box.ctl.promote() return true")
			}

			c.waitTrue("box.info.election.leader ~= 0", names...)
			require.Len(t, c.writable(names...), 1)
		})
	}
}

// TestTarantool_killedBeforeUser checks that an instance that was killed right
// after the bootstrap creates the user when it is started again.
func TestTarantool_killedBeforeUser(t *testing.T) {
	for _, mode := range []string{electionOff, electionCandidate} {
		t.Run(mode, func(t *testing.T) {
			c := newCluster(t, "a")
			c.params.BoxCfg = map[string]any{
				"election_mode":       mode,
				"replication_timeout": 0.3,
			}
			c.build()

			script := c.scripts["a"]
			head, _, ok := bytes.Cut(script, []byte(bootstrapMarker))
			require.True(t, ok)

			c.scripts["a"] = append(bytes.Clone(head), "os.exit(7)\n"...)
			c.start("a")
			require.Equal(t, 7, c.wait("a"))

			c.scripts["a"] = script
			c.start("a")
			c.waitReady("a")
			require.Equal(t, []string{"a"}, c.writable("a"))
		})
	}
}

func TestTarantool_failingInit(t *testing.T) {
	cases := map[string]struct{ script, message string }{
		"error":        {"local function f() error('init error') end\nf()", "init error"},
		"syntax error": {"local = 1", "expected near '='"},
		"box error":    {"box.space._space:insert({1})", "Tuple field"},
		"table":        {"error({code = 1})", "table: 0x"},
		"error with a running fiber": {
			"require('fiber').new(function() while true do require('fiber').sleep(0.01) end end)\n" +
				"require('fiber').sleep(0.1)\nerror('init error')",
			"init error",
		},
		"missing module": {"require('no_such_module')", "module 'no_such_module' not found"},
		// A single Tarantool log entry is limited to 16 KiB.
		"long error": {"error(string.rep('x', 32768) .. 'end of error')", "end of error"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t, "a")
			c.writeInit(map[string]string{"init.lua": tc.script})
			c.build()

			start := time.Now()
			c.start("a")
			require.Equal(t, 1, c.wait("a"))
			require.Less(t, time.Since(start), waitTimeout)
			require.Contains(t, c.log("a"), "testcluster: the init script failed")
			require.Contains(t, c.log("a"), tc.message)
			require.Contains(t, c.log("a"), "stack traceback")
		})
	}
}

func TestTarantool_invalidOption(t *testing.T) {
	c := newCluster(t, "a")
	c.params.BoxCfg = map[string]any{"no_such_option": 1}
	c.build()

	c.start("a")
	require.Equal(t, 1, c.wait("a"))
	require.Contains(t, c.log("a"), "no_such_option")
}

// TestTarantool_orphanLimit checks that the init script is not delayed forever.
// The state is emulated: a real one needs an unusual failure of a peer.
func TestTarantool_orphanLimit(t *testing.T) {
	const template = `
        local polls = 0
        rawset(_G, 'box', {info = setmetatable({}, {__index = function()
            polls = polls + 1
            return polls < %d and 'orphan' or 'running'
        end})})
        require('log').warn = function(fmt, ...) print(fmt:format(...)) end
        local orphan_timeout = %s
        %s
        print('polls: ' .. (polls >= %[1]d and 'all' or 'some'))
        os.exit(0)
    `

	out, err := runScript(t, fmt.Appendf(nil, template, 5, "60", luaOrphan))
	require.NoError(t, err)
	require.Equal(t, "polls: all\n", out)

	out, err = runScript(t, fmt.Appendf(nil, template, 1000000, "0.05", luaOrphan))
	require.NoError(t, err)
	require.Contains(t, out, "the instance is still an orphan after 0 seconds")
	require.Contains(t, out, "polls: some\n")
}

package bootscript

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
)

func testParams() Params {
	return Params{
		Topology: topology.Params{
			Replicasets: []topology.Replicaset{
				{Name: "r1", Instances: []string{"a", "b", "c"}, Leader: "b"},
				{Name: "r2", Instances: []string{"d"}},
			},
			Dir:       "/cluster",
			SocketDir: "/sockets",
			User:      "testcluster",
			Password:  "secret",
		},
	}
}

func TestBuild(t *testing.T) {
	p := testParams()
	p.Init = "/app/init.lua"
	p.BoxCfg = map[string]any{"log_level": 6, "custom_proc_title": "title"}

	scripts, err := Build(p)
	require.NoError(t, err)
	require.Len(t, scripts, 4)

	a, b, d := string(scripts["a"]), string(scripts["b"]), string(scripts["d"])

	require.Contains(t, a, `["listen"] = "unix/:/sockets/a.sock"`)
	require.Contains(t, a, `["replication"] = {"testcluster:secret@unix/:/sockets/a.sock", `+
		`"testcluster:secret@unix/:/sockets/b.sock", "testcluster:secret@unix/:/sockets/c.sock"}`)
	require.Contains(t, a, `["instance_uuid"] = "`+topology.InstanceUUID("a")+`"`)
	require.Contains(t, a, `["replicaset_uuid"] = "`+topology.ReplicasetUUID("r1")+`"`)
	require.Contains(t, a, `["work_dir"] = "/cluster/a"`)
	require.Contains(t, a, `["log_level"] = 6`)
	require.Contains(t, a, `["custom_proc_title"] = "title"`)
	require.Contains(t, a, `local init, app = "/app/init.lua", "/app"`)

	require.Contains(t, a, `["read_only"] = true`)
	require.Contains(t, b, `["read_only"] = false`)
	require.Contains(t, d, `["read_only"] = false`)
	require.Contains(t, d, `["replication"] = {"testcluster:secret@unix/:/sockets/d.sock"}`)
}

func TestBuild_withoutInit(t *testing.T) {
	scripts, err := Build(testParams())
	require.NoError(t, err)
	require.NotContains(t, string(scripts["a"]), "dofile")
}

func TestBuild_deterministic(t *testing.T) {
	p := testParams()
	p.BoxCfg = map[string]any{}
	for _, option := range []string{"a", "b", "c", "d", "e", "f"} {
		p.BoxCfg[option] = map[string]any{"x": 1, "y": 2, "z": 3}
	}

	want, err := Build(p)
	require.NoError(t, err)

	for range 20 {
		got, err := Build(p)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestBuild_elections(t *testing.T) {
	for mode, enabled := range map[any]bool{
		nil: false, "": false, "off": false, "candidate": true, "manual": true,
	} {
		p := testParams()
		p.Topology.Replicasets[0].Leader = ""
		p.BoxCfg = map[string]any{"election_mode": mode}

		scripts, err := Build(p)
		require.NoError(t, err)
		require.Contains(t, string(scripts["a"]), `["read_only"] = false`)

		if enabled {
			require.Contains(t, string(scripts["b"]), `["read_only"] = false`)
		} else {
			require.Contains(t, string(scripts["b"]), `["read_only"] = true`)
		}
	}
}

func TestBuild_invalid(t *testing.T) {
	cases := map[string]struct {
		change func(p *Params)
		err    string
	}{
		"overrides": {
			func(p *Params) { p.Topology.Overrides = map[string]any{"a": 1} }, "overrides",
		},
		"no replicasets": {
			func(p *Params) { p.Topology.Replicasets = nil }, "invalid topology",
		},
		"unknown leader": {
			func(p *Params) { p.Topology.Replicasets[0].Leader = "d" }, "invalid topology",
		},
		"user with a colon": {
			func(p *Params) { p.Topology.User = "a:b" }, `user name "a:b" contains ':'`,
		},
		"built-in user": {
			func(p *Params) { p.Topology.User = "admin" }, "reserved",
		},
		"password with an at sign": {
			func(p *Params) { p.Topology.Password = "a@b" }, "the password contains '@'",
		},
		"password with a percent sign": {
			func(p *Params) { p.Topology.Password = "a%40b" }, "the password contains '%'",
		},
		"non-ASCII password": {
			func(p *Params) { p.Topology.Password = "ы" }, "the password contains",
		},
		"socket directory with a colon": {
			func(p *Params) { p.Topology.SocketDir = "/a:b" }, "socket path",
		},
		"null byte in the directory": {
			func(p *Params) { p.Topology.Dir = "/a\x00b" }, "null byte",
		},
		"relative init script": {
			func(p *Params) { p.Init = "init.lua" }, "not an absolute path",
		},
		"init script with a semicolon": {
			func(p *Params) { p.Init = "/a;b/init.lua" }, "contains ';'",
		},
		"unsupported value": {
			func(p *Params) { p.BoxCfg = map[string]any{"a": math.NaN()} }, `option "a"`,
		},
		"voters only": {
			func(p *Params) { p.BoxCfg = map[string]any{"election_mode": "voter"} },
			`"election_mode"`,
		},
		"leader with elections": {
			func(p *Params) { p.BoxCfg = map[string]any{"election_mode": "candidate"} },
			"a leader cannot be set",
		},
		"uncomparable election mode": {
			func(p *Params) { p.BoxCfg = map[string]any{"election_mode": []any{}} },
			`"election_mode"`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			p := testParams()
			tc.change(&p)

			_, err := Build(p)
			require.ErrorContains(t, err, tc.err)
		})
	}
}

func TestBuild_reservedOptions(t *testing.T) {
	for option := range reservedOptions {
		p := testParams()
		p.BoxCfg = map[string]any{option: nil}

		_, err := Build(p)
		require.ErrorContains(t, err, option)
	}
}

func TestBuildApp(t *testing.T) {
	t.Parallel()

	script, err := BuildApp(`/app "1"/init.lua`)
	require.NoError(t, err)
	require.Contains(t, string(script), `"/app \"1\"/init.lua", "/app \"1\""`)
	require.NotContains(t, string(script), "box.cfg")

	_, err = BuildApp("init.lua")
	require.ErrorContains(t, err, "is not an absolute path")

	_, err = BuildApp("/a;b/init.lua")
	require.ErrorContains(t, err, "contains ';'")
}

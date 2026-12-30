package topology_test

import (
	"encoding/json"
	"maps"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
)

type object = map[string]any

func params(replicasets ...topology.Replicaset) topology.Params {
	return topology.Params{
		Replicasets: replicasets,
		Dir:         "/work/cluster",
		SocketDir:   "/tmp/tc",
		User:        "testcluster",
		Password:    "secret",
	}
}

func threeNodes() topology.Params {
	return params(topology.Replicaset{Name: "r1", Instances: []string{"a", "b", "c"}})
}

// instance returns the generated options of an instance with extra options of
// the section "database".
func instance(name string, database object) object {
	section := object{"instance_uuid": topology.InstanceUUID(name)}
	maps.Copy(section, database)

	return object{"database": section}
}

func replicasetDatabase(name string) object {
	return object{"replicaset_uuid": topology.ReplicasetUUID(name)}
}

func build(t *testing.T, p topology.Params) object {
	t.Helper()

	data, err := topology.Build(p)
	require.NoError(t, err)

	var conf object
	require.NoError(t, json.Unmarshal(data, &conf))

	return conf
}

// get returns a nested value. It fails if any section on the way is missing.
func get(t *testing.T, conf object, path string) any {
	t.Helper()

	var value any = conf
	for key := range strings.SplitSeq(path, ".") {
		section, ok := value.(object)
		require.True(t, ok, "%s: no section with %s", path, key)
		require.Contains(t, section, key, path)
		value = section[key]
	}

	return value
}

func TestBuild_verifiedShape(t *testing.T) {
	const expected = `{
"credentials":{"users":{"testcluster":{"password":"secret","roles":["super"]}}},
"iproto":{"listen":[{"uri":"unix/:/tmp/tc/{{ instance_name }}.sock"}],
	"advertise":{"peer":{"login":"testcluster"}}},
"console":{"enabled":false},"log":{"to":"stderr"},
"process":{"work_dir":"/work/cluster/{{ instance_name }}",
	"pid_file":"/work/cluster/{{ instance_name }}/tarantool.pid"},
"snapshot":{"dir":"/work/cluster/{{ instance_name }}/snap"},
"wal":{"dir":"/work/cluster/{{ instance_name }}/wal"},
"vinyl":{"dir":"/work/cluster/{{ instance_name }}/vinyl"},
"replication":{"failover":"manual"},
"groups":{"default":{"replicasets":{"r1":{"leader":"a",
	"database":{"replicaset_uuid":"8484fcee-73c4-5b64-b07e-697e32f6914d"},
	"instances":{
		"a":{"database":{"instance_uuid":"12f77d1c-dbed-5ac7-9b4e-6a9f4dc79e8e"}},
		"b":{"database":{"instance_uuid":"08f2d3a5-d24d-525c-8194-c87a9a7b5291"}},
		"c":{"database":{"instance_uuid":"1f9d9da6-fd6d-5561-9fd3-c2ebe3071234"}}}}}}}}`

	data, err := topology.Build(threeNodes())
	require.NoError(t, err)
	require.JSONEq(t, expected, string(data))
}

func TestBuild_severalReplicasets(t *testing.T) {
	conf := build(t, params(
		topology.Replicaset{Name: "r1", Instances: []string{"a", "b"}, Leader: "b"},
		topology.Replicaset{Name: "r2", Instances: []string{"c"}},
	))

	require.Equal(t, object{
		"r1": object{"leader": "b", "database": replicasetDatabase("r1"),
			"instances": object{"a": instance("a", nil), "b": instance("b", nil)}},
		"r2": object{"leader": "c", "database": replicasetDatabase("r2"),
			"instances": object{"c": instance("c", nil)}},
	}, get(t, conf, "groups.default.replicasets"))
}

func TestInstancePaths_agreeWithConfiguration(t *testing.T) {
	p := threeNodes()
	conf := build(t, p)

	require.Equal(t, topology.Paths{
		Dir:    "/work/cluster/b",
		Log:    "/work/cluster/b/tarantool.log",
		Snap:   "/work/cluster/b/snap",
		WAL:    "/work/cluster/b/wal",
		Vinyl:  "/work/cluster/b/vinyl",
		Socket: "/tmp/tc/b.sock",
	}, topology.InstancePaths(p, "b"))

	for _, name := range p.Replicasets[0].Instances {
		paths := topology.InstancePaths(p, name)
		expand := func(path string) string {
			return strings.ReplaceAll(get(t, conf, path).(string), "{{ instance_name }}", name)
		}

		require.Equal(t, paths.Dir, expand("process.work_dir"))
		require.Equal(t, paths.Snap, expand("snapshot.dir"))
		require.Equal(t, paths.WAL, expand("wal.dir"))
		require.Equal(t, paths.Vinyl, expand("vinyl.dir"))

		listen := get(t, conf, "iproto.listen").([]any)
		uri := listen[0].(object)["uri"].(string)
		require.Equal(t, "unix/:"+paths.Socket,
			strings.ReplaceAll(uri, "{{ instance_name }}", name))
	}
}

func TestBuild_mergesOverrides(t *testing.T) {
	p := threeNodes()
	p.Overrides = object{
		"log":         object{"level": "debug", "modules": map[string]string{"a.b": "info"}},
		"wal":         map[string]string{"mode": "fsync"},
		"replication": object{"timeout": 0.5},
		"console":     nil,
		"app":         object{"file": "init.lua", "cfg": object{"list": []int{1, 2}}},
		"memtx":       object{"memory": int64(9007199254740993)},
		"credentials": object{"users": object{"guest": object{"roles": []string{"super"}}}},
		"groups": object{"default": object{"replicasets": object{"r1": object{
			"instances": object{"b": object{"iproto": object{"threads": 2}}},
		}}}},
	}

	data, err := topology.Build(p)
	require.NoError(t, err)
	require.Contains(t, string(data), "9007199254740993", "Integers must keep precision.")

	conf := build(t, p)
	require.Equal(t, object{
		"to": "stderr", "level": "debug", "modules": object{"a.b": "info"},
	}, conf["log"])
	require.Equal(t, object{
		"dir": "/work/cluster/{{ instance_name }}/wal", "mode": "fsync",
	}, conf["wal"], "Typed maps must be merged too.")
	require.Equal(t, object{"failover": "manual", "timeout": 0.5}, conf["replication"])
	require.Nil(t, get(t, conf, "console"))
	require.Equal(t, []any{1.0, 2.0}, get(t, conf, "app.cfg.list"))
	require.Contains(t, get(t, conf, "credentials.users"), "testcluster")
	require.Contains(t, get(t, conf, "credentials.users"), "guest")
	second := instance("b", nil)
	second["iproto"] = object{"threads": 2.0}
	require.Equal(t, object{
		"leader":    "a",
		"database":  replicasetDatabase("r1"),
		"instances": object{"a": instance("a", nil), "b": second, "c": instance("c", nil)},
	}, get(t, conf, "groups.default.replicasets.r1"))
}

func TestBuild_doesNotModifyOverrides(t *testing.T) {
	overrides := func() object {
		return object{
			"replication": object{"failover": "off"},
			"log":         object{"level": "info"},
			"groups": object{"default": object{"replicasets": object{"r1": object{
				"instances": object{"a": object{"database": object{"use_mvcc_engine": true}}},
			}}}},
		}
	}

	p := threeNodes()
	p.Overrides = overrides()

	conf := build(t, p)
	require.Equal(t, overrides(), p.Overrides)
	require.Equal(t, instance("a", object{"use_mvcc_engine": true, "mode": "rw"}),
		get(t, conf, "groups.default.replicasets.r1.instances.a"))
}

func TestBuild_failover(t *testing.T) {
	replicaset := func(options object) object {
		return object{"groups": object{"default": object{"replicasets": object{"r1": options}}}}
	}
	failover := func(value any) object {
		return object{"replication": object{"failover": value}}
	}
	withFailoverOff := func(conf object) object {
		conf["replication"] = object{"failover": "off"}
		return conf
	}

	plain, writable := instance("a", nil), instance("a", object{"mode": "rw"})
	cases := []struct {
		name      string
		overrides object
		leader    any
		first     object
	}{
		{"manual by default", nil, "a", plain},
		{"explicit manual", failover("manual"), "a", plain},
		{"off", failover("off"), nil, writable},
		{"reset to the default of Tarantool", failover(nil), nil, writable},
		{"election", failover("election"), nil, plain},
		{"supervised", failover("supervised"), nil, plain},
		{"off in a group", object{"groups": object{"default": failover("off")}}, nil, writable},
		{"election in a replicaset", replicaset(failover("election")), nil, plain},
		{
			"off with a global mode",
			withFailoverOff(object{"database": object{"mode": "rw"}}),
			nil, plain,
		},
		{
			"off with a mode of a replicaset",
			withFailoverOff(replicaset(object{"database": object{"mode": "rw"}})),
			nil, plain,
		},
		{
			"off with a mode of another instance",
			withFailoverOff(replicaset(object{"instances": object{
				"b": object{"database": object{"mode": "rw"}},
			}})),
			nil, plain,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := threeNodes()
			p.Overrides = tc.overrides

			conf := build(t, p)
			rs := get(t, conf, "groups.default.replicasets.r1").(object)
			require.Equal(t, tc.leader, rs["leader"])
			require.Equal(t, tc.first, get(t, rs, "instances.a"))
		})
	}
}

func TestBuild_failoverPerReplicaset(t *testing.T) {
	p := params(
		topology.Replicaset{Name: "r1", Instances: []string{"a", "b"}, Leader: "b"},
		topology.Replicaset{Name: "r2", Instances: []string{"c", "d"}},
	)
	p.Overrides = object{"groups": object{"default": object{"replicasets": object{
		"r2": object{"replication": object{"failover": "election"}},
	}}}}

	conf := build(t, p)
	require.Equal(t, "b", get(t, conf, "groups.default.replicasets.r1.leader"))
	require.NotContains(t, get(t, conf, "groups.default.replicasets.r2"), "leader")
}

func TestBuild_invalidParams(t *testing.T) {
	longName := strings.Repeat("a", 64)

	cases := []struct {
		name     string
		change   func(p *topology.Params)
		expected string
	}{
		{"no replicasets", func(p *topology.Params) { p.Replicasets = nil },
			"the cluster has no replicasets"},
		{"no instances", func(p *topology.Params) { p.Replicasets[0].Instances = nil },
			`replicaset "r1": no instances`},
		{"empty replicaset name", func(p *topology.Params) { p.Replicasets[0].Name = "" },
			`replicaset "": the name is empty`},
		{"empty instance name", func(p *topology.Params) { p.Replicasets[0].Instances[1] = "" },
			`instance "": the name is empty`},
		{"duplicate instance", func(p *topology.Params) { p.Replicasets[0].Instances[1] = "a" },
			`instance "a": the name is already used in replicaset "r1"`},
		{"duplicate instance in another replicaset", func(p *topology.Params) {
			p.Replicasets = append(p.Replicasets,
				topology.Replicaset{Name: "r2", Instances: []string{"c"}})
		}, `replicaset "r2": instance "c": the name is already used in replicaset "r1"`},
		{"duplicate replicaset", func(p *topology.Params) {
			p.Replicasets = append(p.Replicasets,
				topology.Replicaset{Name: "r1", Instances: []string{"d"}})
		}, `replicaset "r1": the name is not unique`},
		{"path in a name", func(p *topology.Params) { p.Replicasets[0].Instances[0] = "../a" },
			`instance "../a": the name must start with`},
		{"uppercase name", func(p *topology.Params) { p.Replicasets[0].Instances[0] = "A" },
			`instance "A": the name must start with`},
		{"trailing newline", func(p *topology.Params) { p.Replicasets[0].Instances[0] = "a\n" },
			`instance "a\n": the name must start with`},
		{"name starts with a digit", func(p *topology.Params) { p.Replicasets[0].Name = "1r" },
			`replicaset "1r": the name must start with`},
		{"long name", func(p *topology.Params) { p.Replicasets[0].Name = longName },
			"at most 63 characters"},
		{"foreign leader", func(p *topology.Params) { p.Replicasets[0].Leader = "z" },
			`leader "z" is not an instance of the replicaset`},
		{"relative directory", func(p *topology.Params) { p.Dir = "work" },
			`the cluster directory "work" is not an absolute path`},
		{"empty socket directory", func(p *topology.Params) { p.SocketDir = "" },
			`the socket directory "" is not an absolute path`},
		{"template in a directory", func(p *topology.Params) { p.Dir = "/work/{{1_2}}" },
			"Tarantool would treat it as a template"},
		{"space in a socket directory", func(p *topology.Params) { p.SocketDir = "/tmp/a b" },
			"characters that are not allowed in a URI"},
		{"no user", func(p *topology.Params) { p.User = "" }, "the service user has no name"},
		{"no password", func(p *topology.Params) { p.Password = "" },
			"the service user has no password"},
		{"leader with election", func(p *topology.Params) {
			p.Replicasets[0].Leader = "a"
			p.Overrides = object{"replication": object{"failover": "election"}}
		}, `leader "a" cannot be set with replication.failover "election", only with "manual"`},
		{"unsupported type", func(p *topology.Params) {
			p.Overrides = object{"app": object{"cfg": func() {}}}
		}, "overrides: json: unsupported type"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := threeNodes()
			tc.change(&p)

			data, err := topology.Build(p)
			require.ErrorContains(t, err, tc.expected)
			require.Nil(t, data)
		})
	}
}

func TestBuild_protectedOverrides(t *testing.T) {
	const managed = " is managed by the test cluster and cannot be changed"

	inReplicaset := func(options any) object {
		return object{"groups": object{"default": object{"replicasets": object{"r1": options}}}}
	}

	cases := []struct {
		name      string
		overrides object
		expected  string
	}{
		{"listen", object{"iproto": object{"listen": []any{}}}, "iproto.listen" + managed},
		{"peer", object{"iproto": object{"advertise": object{"peer": object{"login": "u"}}}},
			"iproto.advertise.peer" + managed},
		{"service user", object{"credentials": object{"users": object{"testcluster": nil}}},
			"credentials.users.testcluster" + managed},
		{"log", object{"log": object{"to": "file"}}, "log.to" + managed},
		{"work directory", object{"process": object{"work_dir": "/"}},
			"process.work_dir" + managed},
		{"pid file", object{"process": object{"pid_file": "/"}}, "process.pid_file" + managed},
		{"background", object{"process": object{"background": true}},
			"process.background" + managed},
		{"snapshot", object{"snapshot": object{"dir": "/"}}, "snapshot.dir" + managed},
		{"WAL", object{"wal": object{"dir": "/"}}, "wal.dir" + managed},
		{"vinyl", object{"vinyl": object{"dir": "/"}}, "vinyl.dir" + managed},
		{"instance UUID", inReplicaset(object{"instances": object{
			"b": object{"database": object{"instance_uuid": "x"}},
		}}), "groups.default.replicasets.r1.instances.b.database.instance_uuid" + managed},
		{"replicaset UUID", inReplicaset(object{"database": object{"replicaset_uuid": nil}}),
			"groups.default.replicasets.r1.database.replicaset_uuid" + managed},
		{"typed map", object{"wal": map[string]string{"dir": "/"}}, "wal.dir" + managed},
		{"removed section", object{"iproto": nil}, "iproto must be a map"},
		{"leader", inReplicaset(object{"leader": "b"}),
			"groups.default.replicasets.r1.leader" + managed},
		{"group scope", object{"groups": object{"default": object{"wal": object{"dir": "/"}}}},
			"groups.default.wal.dir" + managed},
		{"instance scope", inReplicaset(object{"instances": object{
			"b": object{"wal": object{"dir": "/"}},
		}}), "groups.default.replicasets.r1.instances.b.wal.dir" + managed},
		{"conditional", object{"conditional": []any{
			object{"if": "tarantool_version >= 3.2.0", "wal": object{"dir": "/"}},
		}}, "conditional[0].wal.dir" + managed},
		{"removed groups", object{"groups": nil}, "groups must be a map"},
		{"removed replicaset", inReplicaset(nil), "groups.default.replicasets.r1 must be a map"},
		{"unknown group", object{"groups": object{"g": object{}}},
			"groups.g is not a part of the cluster"},
		{"unknown replicaset", object{"groups": object{"default": object{
			"replicasets": object{"r2": object{}},
		}}}, "groups.default.replicasets.r2 is not a part of the cluster"},
		{"unknown instance", inReplicaset(object{"instances": object{"d": object{}}}),
			"groups.default.replicasets.r1.instances.d is not a part of the cluster"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := threeNodes()
			p.Overrides = tc.overrides

			_, err := topology.Build(p)
			require.ErrorContains(t, err, "overrides: "+tc.expected)
		})
	}
}

func TestBuild_reportsAllProblems(t *testing.T) {
	p := params(
		topology.Replicaset{Name: "R", Instances: []string{"a", "a"}},
		topology.Replicaset{Name: "r2", Instances: []string{"b"}, Leader: "b"},
		topology.Replicaset{Name: "r3"},
	)
	p.Dir = ""
	p.Overrides = object{
		"replication": object{"failover": "off"},
		"wal":         object{"dir": "/"},
	}

	_, err := topology.Build(p)
	for _, expected := range []string{
		`replicaset "R": the name must start with`,
		`instance "a": the name is already used`,
		`leader "b" cannot be set with replication.failover "off"`,
		`replicaset "r3": no instances`,
		"cluster directory",
		"overrides: wal.dir",
	} {
		require.ErrorContains(t, err, expected)
	}
}

func TestBuild_socketPathLimit(t *testing.T) {
	limit := 107
	if runtime.GOOS != "linux" {
		limit = 103
	}

	p := params(topology.Replicaset{Name: "r1", Instances: []string{"a", "long-name"}})
	p.SocketDir = "/tmp/"
	base := len(topology.InstancePaths(p, "long-name").Socket) + len("/")
	p.SocketDir = filepath.Join(p.SocketDir, strings.Repeat("s", limit-base))
	require.Len(t, topology.InstancePaths(p, "long-name").Socket, limit)

	_, err := topology.Build(p)
	require.NoError(t, err)

	p.SocketDir += "s"
	_, err = topology.Build(p)
	require.ErrorContains(t, err, `instance "long-name": the socket path`)
	require.ErrorContains(t, err, "TMPDIR")
	require.NotContains(t, err.Error(), `instance "a"`, "A shorter name still fits.")
}

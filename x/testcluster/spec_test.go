package testcluster_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/testcluster"
)

// fakeBinary returns a path to a script that only prints a version.
func fakeBinary(name string) string {
	return filepath.Join("testdata", "versions", "tarantool-"+name)
}

// fakeReplicaset returns a replicaset with an instance per version. The
// instances are called a, b and so on.
func fakeReplicaset(versions ...string) testcluster.Replicaset {
	rs := testcluster.Replicaset{Name: "r"}
	for idx, version := range versions {
		rs.Instances = append(rs.Instances, testcluster.InstanceSpec{
			Name:   string(rune('a' + idx)),
			Binary: fakeBinary(version),
		})
	}

	return rs
}

func TestNew_backend(t *testing.T) {
	t.Parallel()

	config := map[string]any{"replication": map[string]any{"timeout": 0.5}}
	boxCfg := map[string]any{"replication_timeout": 0.5}

	for _, test := range []struct {
		name string
		spec testcluster.Spec
		// want is a file in the directory of the cluster.
		want string
		err  string
	}{
		{"new", testcluster.Spec{
			Replicasets: []testcluster.Replicaset{fakeReplicaset("3.0", "3.0")},
		}, "config", ""},
		{"old", testcluster.Spec{
			Replicasets: []testcluster.Replicaset{fakeReplicaset("2.11")},
		}, "script", ""},
		{"mixed", testcluster.Spec{
			Replicasets: []testcluster.Replicaset{fakeReplicaset("2.11", "3.8")},
		}, "script", ""},
		{"new with a script", testcluster.Spec{
			Replicasets: []testcluster.Replicaset{fakeReplicaset("3.8")},
			Backend:     testcluster.BackendScript,
			BoxCfg:      boxCfg,
		}, "script", ""},
		{"options of both, new", testcluster.Spec{
			Replicasets: []testcluster.Replicaset{fakeReplicaset("3.8")},
			Config:      config,
			BoxCfg:      boxCfg,
		}, "config", ""},
		{"options of both, old", testcluster.Spec{
			Replicasets: []testcluster.Replicaset{fakeReplicaset("2.11")},
			Config:      config,
			BoxCfg:      boxCfg,
		}, "script", ""},
		{"only Config, old", testcluster.Spec{
			Replicasets: []testcluster.Replicaset{fakeReplicaset("2.11")},
			Config:      config,
		}, "", "Config is set, but the instances are configured with box.cfg"},
		{"only BoxCfg, new", testcluster.Spec{
			Replicasets: []testcluster.Replicaset{fakeReplicaset("3.0")},
			BoxCfg:      boxCfg,
		}, "", "BoxCfg is set, but the instances are configured with config.yaml"},
		{"config, old", testcluster.Spec{
			Replicasets: []testcluster.Replicaset{fakeReplicaset("3.0", "2.11")},
			Backend:     testcluster.BackendConfig,
		}, "", "BackendConfig needs Tarantool 3.0 or newer"},
		{"unknown", testcluster.Spec{
			Replicasets: []testcluster.Replicaset{fakeReplicaset("3.0")},
			Backend:     testcluster.Backend(7),
		}, "", "unknown backend Backend(7)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			test.spec.Name = t.Name()
			c, err := testcluster.New(test.spec)
			if test.err != "" {
				require.ErrorContains(t, err, test.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.want, testcluster.BackendOf(c).String())
			require.NoError(t, c.Close())
			require.NoDirExists(t, c.Dir())
		})
	}
}

func TestNew_requirements(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name     string
		versions []string
		require  []testcluster.Requirement
		err      string
	}{
		{"met", []string{"3.0", "3.8"}, []testcluster.Requirement{
			testcluster.MinVersion(3, 0), testcluster.MinVersion(2, 12),
		}, ""},
		{"enterprise", []string{"ee-3.4"}, []testcluster.Requirement{
			testcluster.Enterprise(), testcluster.MinVersion(3, 4),
		}, ""},
		{"not enterprise", []string{"3.8"},
			[]testcluster.Requirement{testcluster.Enterprise()},
			`Tarantool Enterprise is needed, got "Tarantool 3.8.1-0-g1"`},
		{"minor", []string{"3.0"}, []testcluster.Requirement{testcluster.MinVersion(3, 1)},
			`Tarantool 3.1 or newer is needed, got "Tarantool 3.0.0-0-g1"`},
		{"one of the instances", []string{"3.8", "3.0"},
			[]testcluster.Requirement{testcluster.MinVersion(3, 1)},
			`got "Tarantool 3.0.0-0-g1"`},
		{"1.10", []string{"1.10"}, nil, "Tarantool 2.11 or newer is needed"},
		{"2.10", []string{"2.10"}, nil, "Tarantool 2.11 or newer is needed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			c, err := testcluster.New(testcluster.Spec{
				Name:        t.Name(),
				Replicasets: []testcluster.Replicaset{fakeReplicaset(test.versions...)},
				Require:     test.require,
			})
			if test.err != "" {
				require.ErrorIs(t, err, testcluster.ErrRequirement)
				require.ErrorContains(t, err, test.err)
				return
			}
			require.NoError(t, err)
			require.NoError(t, c.Close())
		})
	}
}

// TestNew_mixedVersions checks that a replicaset is created by the oldest
// version.
func TestNew_mixedVersions(t *testing.T) {
	t.Parallel()

	withLeader := func(rs testcluster.Replicaset, leader string) testcluster.Replicaset {
		rs.Leader = leader
		return rs
	}

	for _, test := range []struct {
		name     string
		rs       testcluster.Replicaset
		election bool
		err      string
	}{
		{"default leader is old", fakeReplicaset("2.11", "3.8"), false, ""},
		{"default leader is new", fakeReplicaset("3.8", "2.11"), false,
			`leader "a" runs "Tarantool 3.8.1-0-g1", but instance "b" runs ` +
				`"Tarantool 2.11.5-0-g1"`},
		{"leader is old", withLeader(fakeReplicaset("3.8", "2.11"), "b"), false, ""},
		{"leader is new", withLeader(fakeReplicaset("2.11", "3.8"), "b"), false,
			`leader "b" runs`},
		{"config, leader is old", fakeReplicaset("3.0", "3.8"), false, ""},
		{"config, leader is new", fakeReplicaset("3.8", "3.0"), false, `leader "a" runs`},
		{"election", fakeReplicaset("2.11", "3.8"), true, "it needs a fixed leader"},
		{"config, election", fakeReplicaset("3.0", "3.8"), true, "it needs a fixed leader"},
		{"election of one version", fakeReplicaset("3.8", "3.8"), true, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			spec := anyVersion(testcluster.Spec{
				Name:        t.Name(),
				Replicasets: []testcluster.Replicaset{test.rs},
			})
			if test.election {
				spec.Config["replication"] = map[string]any{"failover": "election"}
				spec.BoxCfg["election_mode"] = "candidate"
			}

			c, err := testcluster.New(spec)
			if test.err != "" {
				require.ErrorContains(t, err, test.err)
				return
			}
			require.NoError(t, err)
			require.NoError(t, c.Close())
		})
	}
}

func TestNew_errors(t *testing.T) {
	t.Parallel()

	valid := []testcluster.Replicaset{fakeReplicaset("3.8")}
	app := testcluster.Dir("testdata/app")

	for _, test := range []struct {
		name string
		spec testcluster.Spec
		err  string
	}{
		{"no name", testcluster.Spec{Replicasets: valid}, "has no Name"},
		{"no instances", testcluster.Spec{Name: "x"}, "has no instances"},
		{"topology", testcluster.Spec{
			Name:        "x",
			Replicasets: []testcluster.Replicaset{fakeReplicaset("3.8"), fakeReplicaset("3.8")},
		}, "the name is not unique"},
		{"leader", testcluster.Spec{
			Name:        "x",
			Replicasets: []testcluster.Replicaset{{Name: "r", Instances: valid[0].Instances, Leader: "z"}},
		}, `leader "z" is not an instance`},
		{"config", testcluster.Spec{
			Name: "x", Replicasets: valid,
			Config: map[string]any{"wal": map[string]any{"dir": "/x"}},
		}, "wal.dir is managed by the test cluster"},
		{"config type", testcluster.Spec{
			Name: "x", Replicasets: valid,
			Config: map[string]any{"wal": func() {}},
		}, "invalid Config"},
		{"box.cfg", testcluster.Spec{
			Name: "x", Replicasets: valid, Backend: testcluster.BackendScript,
			BoxCfg: map[string]any{"listen": 3301},
		}, `box.cfg option "listen" cannot be set`},
		{"init without app", testcluster.Spec{
			Name: "x", Replicasets: valid, Init: "init.lua",
		}, "App is not set"},
		{"absolute init", testcluster.Spec{
			Name: "x", Replicasets: valid, App: app, Init: "/init.lua",
		}, "is not a path inside of the directory of App"},
		{"outer init", testcluster.Spec{
			Name: "x", Replicasets: valid, App: app, Init: "../init.lua",
		}, "is not a path inside of the directory of App"},
		{"two scripts", testcluster.Spec{
			Name: "x", Replicasets: valid, App: app, Init: "init.lua",
			Config: map[string]any{"app": map[string]string{"file": "/x.lua"}},
		}, "Config sets app.file, but Init is set too"},
		{"nil condition", testcluster.Spec{
			Name: "x", Replicasets: valid, Ready: []testcluster.Condition{nil},
		}, "Ready[0] is nil"},
		{"empty requirement", testcluster.Spec{
			Name: "x", Replicasets: valid, Require: []testcluster.Requirement{{}},
		}, "Require[0] is empty"},
		{"timeout", testcluster.Spec{
			Name: "x", Replicasets: valid, StartTimeout: -1,
		}, "is negative"},
		{"version", testcluster.Spec{
			Name: "x", Replicasets: []testcluster.Replicaset{fakeReplicaset("unknown")},
		}, `unexpected output "Not the version.\n"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			_, err := testcluster.New(test.spec)
			require.ErrorContains(t, err, test.err)
			require.NotErrorIs(t, err, testcluster.ErrRequirement)
		})
	}
}

func TestNew_binary(t *testing.T) {
	root := t.TempDir()
	t.Setenv("TNT_TEST_ARTIFACTS", root)
	t.Setenv("TARANTOOL_BIN", "no-such-tarantool")

	spec := testcluster.Spec{
		Name:        "binary",
		Replicasets: []testcluster.Replicaset{replicaset("r", "a")},
	}

	_, err := testcluster.New(spec)
	require.ErrorIs(t, err, exec.ErrNotFound)
	require.ErrorContains(t, err, "set TARANTOOL_BIN")
	require.NotErrorIs(t, err, testcluster.ErrRequirement)

	t.Setenv("TARANTOOL_BIN", fakeBinary("2.10"))
	_, err = testcluster.New(spec)
	require.ErrorIs(t, err, testcluster.ErrRequirement)

	// The binary of the instance takes precedence.
	spec.Replicasets[0].Instances[0].Binary = fakeBinary("3.8")
	c, err := testcluster.New(spec)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(root, "x", "testcluster", "binary"), c.Dir())
	require.NoError(t, c.Close())

	// Nothing is left by the failures too.
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestInstanceEnv(t *testing.T) {
	t.Parallel()

	require.Equal(t, []string{"PATH=/bin", "TNT_TEST_ARTIFACTS=/x", "XTT_A=1"},
		testcluster.InstanceEnv([]string{
			"PATH=/bin", "TT_INSTANCE_NAME=a", "TNT_TEST_ARTIFACTS=/x", "TT_CONFIG=", "XTT_A=1",
		}))
}

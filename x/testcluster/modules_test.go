package testcluster_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/testcluster"
)

// greeter returns a source of the module "greeter".
func greeter(t *testing.T, greeting string) testcluster.App {
	t.Helper()

	return writeApp(t, map[string]string{
		".rocks/share/tarantool/greeter.lua": fmt.Sprintf(`return {
            greeting = %q,
            validate = function() end,
            apply = function() rawset(_G, 'applied', true) end,
            stop = function() end,
        }`, greeting),
	})
}

func TestModules(t *testing.T) {
	t.Parallel()

	supported, err := hasConfig()
	require.NoError(t, err)
	want := "for 2.11"
	if supported {
		want = "for 3.0"
	}

	modules := []testcluster.Modules{
		{Since: "2.0", From: greeter(t, "for 2.0")},
		{Since: "3.0", From: greeter(t, "for 3.0")},
		{Since: "2.11", From: greeter(t, "for 2.11")},
		{Since: "99.0", From: greeter(t, "for 99.0")},
	}
	app := writeApp(t, map[string]string{
		"init.lua":   `rawset(_G, 'greeting', require('greeter').greeting)`,
		"custom.lua": `box.cfg({}); rawset(_G, 'greeting', require('greeter').greeting)`,
	})
	requireGreeting := func(t *testing.T, c *testcluster.Cluster) {
		t.Helper()
		for _, i := range c.Instances() {
			res, err := i.Eval(testContext(t), `return greeting`)
			require.NoError(t, err)
			require.Equal(t, []any{want}, res, "instance %s", i.Name())
		}
	}

	forEachBackend(t, func(t *testing.T, backend testcluster.Backend) {
		t.Helper()

		spec := fastReplicaset(backend, "a", "b")
		spec.App, spec.Init, spec.Modules = app, "init.lua", modules
		c := testcluster.Run(t, spec)
		requireGreeting(t, c)
		require.NoError(t, c.Instance("a").Restart(testContext(t)))
		requireGreeting(t, c)
	})

	t.Run("InitScript", func(t *testing.T) {
		t.Parallel()

		c := testcluster.Run(t, testcluster.Spec{
			App: app, InitScript: "custom.lua", Modules: modules,
			Replicasets: []testcluster.Replicaset{replicaset("r", "a")},
		})
		requireGreeting(t, c)
	})

	// Tarantool loads roles before it changes the working directory.
	t.Run("role", func(t *testing.T) {
		t.Parallel()

		c := testcluster.Run(t, testcluster.Spec{
			Modules:     modules,
			Replicasets: []testcluster.Replicaset{replicaset("r", "a")},
			Config:      map[string]any{"roles": []any{"greeter"}},
			Require:     []testcluster.Requirement{testcluster.MinVersion(3, 0)},
		})
		res, err := c.Instance("a").Eval(testContext(t), `return applied`)
		require.NoError(t, err)
		require.Equal(t, []any{true}, res)
	})
}

// TestModules_once checks that a source is prepared once for one version.
func TestModules_once(t *testing.T) {
	t.Parallel()

	source := greeter(t, "hi")
	var envs []testcluster.Env

	spec := fastReplicaset(testcluster.BackendScript, "a", "b")
	spec.Modules = []testcluster.Modules{{Since: "2.11", From: testcluster.AppFunc(
		func(ctx context.Context, env testcluster.Env) (string, error) {
			envs = append(envs, env)
			return source.Prepare(ctx, env)
		})}}
	testcluster.Run(t, spec)

	require.Len(t, envs, 1)
	require.Regexp(t, `^Tarantool `, envs[0].Version)
	require.FileExists(t, envs[0].Tarantool)
	require.NotNil(t, envs[0].Logf)
}

func TestModules_errors(t *testing.T) {
	t.Parallel()

	source := testcluster.Dir("testdata/app")
	for _, test := range []struct {
		name    string
		app     testcluster.App
		modules []testcluster.Modules
		// start tells that New succeeds.
		start  bool
		reason string
	}{
		{"version", nil, []testcluster.Modules{{Since: "3", From: source}}, false,
			`Modules[0].Since: the version "3" must look like "3.0"`},
		{"repeated", nil, []testcluster.Modules{
			{Since: "2.11", From: source}, {Since: "2.11", From: source},
		}, false, `Modules[1].Since: the version "2.11" is repeated`},
		{"no source", nil, []testcluster.Modules{{Since: "2.11"}}, false,
			"Modules[0].From is not set"},
		{"too new", nil, []testcluster.Modules{{Since: "99.0", From: source}}, false,
			"there are no Modules for \"Tarantool "},
		{"not installed", nil, []testcluster.Modules{{Since: "2.11", From: source}}, true,
			"are not installed"},
		{"conflict", greeter(t, "app"), []testcluster.Modules{
			{Since: "2.11", From: greeter(t, "modules")},
		}, true, "has its own .rocks"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			spec := oneNode()
			spec.Name = t.Name()
			spec.App, spec.Modules = test.app, test.modules
			c, err := testcluster.New(spec)
			if !test.start {
				require.ErrorContains(t, err, test.reason)
				require.NotErrorIs(t, err, testcluster.ErrRequirement)
				return
			}
			require.NoError(t, err)
			require.ErrorContains(t, c.Start(testContext(t)), test.reason)
			require.NoError(t, c.Close(testcluster.KeepIf(false)))
		})
	}
}

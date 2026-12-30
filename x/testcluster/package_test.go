package testcluster_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/testcluster"
)

// writePackage creates a package with an installed module. The build itself is
// tested in internal/rocks.
func writePackage(t *testing.T) string {
	t.Helper()

	dir := t.TempDir()
	for name, content := range map[string]string{
		"init.lua":                         `rawset(_G, 'greeting', require('hello').greeting)`,
		".rocks/share/tarantool/hello.lua": `return {greeting = 'Hello!'}`,
	} {
		path := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}

	return dir
}

func TestPackage_off(t *testing.T) {
	t.Setenv("TNT_TEST_TT", "off")

	spec := oneNode()
	spec.App = testcluster.Package(writePackage(t))
	spec.Init = "init.lua"

	tb := &fakeTB{name: t.Name() + "/off"}
	tb.run(func(tb testcluster.TB) {
		c := testcluster.Run(tb, spec)
		res, err := c.Instance("a").Eval(testContext(t), `return greeting`)
		require.NoError(t, err)
		require.Equal(t, []any{"Hello!"}, res)
	})

	require.Empty(t, tb.failure)
	require.Empty(t, tb.errors)
	require.Len(t, tb.logs, 2)
	require.Contains(t, tb.logs[1], "testcluster: TNT_TEST_TT=off")
}

// TestPackage_broken checks that the test fails and is not skipped.
func TestPackage_broken(t *testing.T) {
	t.Setenv("TNT_TEST_TT", "auto")

	spec := oneNode()
	spec.App = testcluster.Package(writePackage(t))

	tb := &fakeTB{name: t.Name() + "/broken"}
	var c *testcluster.Cluster
	tb.run(func(tb testcluster.TB) {
		c = testcluster.Run(tb, spec)
	})

	require.Nil(t, c)
	require.Empty(t, tb.skip)
	supported, err := hasConfig()
	require.NoError(t, err)
	if supported {
		require.Contains(t, tb.failure, "app.manifest.toml")
	} else {
		require.Contains(t, tb.failure, "need Tarantool 3.0 or newer")
	}
	removeFiles(t, tb.dir(t))
}

// TestPackage_once checks that a package is built once per process: a repeated
// build would replace the modules of a running cluster.
func TestPackage_once(t *testing.T) {
	supported, err := hasConfig()
	require.NoError(t, err)
	if !supported {
		t.Skip("Packages need Tarantool 3.")
	}

	// A fake tt counts the builds. The component forbids to rely on a stamp.
	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "tt"), []byte(`#!/bin/sh
case "$*" in
*--help*) echo "--locked" ;;
version) echo "Tarantool CLI version 3.0.0" ;;
*) echo build >> builds ;;
esac
`), 0o755)) //nolint:gosec // It is executable.
	t.Setenv("PATH", bin+string(filepath.ListSeparator)+os.Getenv("PATH"))
	t.Setenv("TNT_TEST_TT", "")

	dir := writePackage(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "app.manifest.toml"),
		[]byte("[[component]]\nname = \"x\"\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "app.manifest.lock"), nil, 0o600))

	for range 2 {
		spec := oneNode()
		spec.App = testcluster.Package(dir)
		spec.Init = "init.lua"
		c := testcluster.Run(t, spec)
		require.NoError(t, c.Close())
	}

	// Another version would replace the modules. Env is what a cluster passes.
	_, err = testcluster.Package(dir).Prepare(testContext(t), testcluster.Env{
		Tarantool: "/bin/tarantool", Version: "Tarantool 3.999.0",
	})
	require.ErrorContains(t, err, "needs another directory")

	builds, err := os.ReadFile(filepath.Join(dir, "builds"))
	require.NoError(t, err)
	require.Equal(t, "build\n", string(builds))
}

// dir returns the directory of the cluster from the log of Run.
func (f *fakeTB) dir(t *testing.T) string {
	t.Helper()

	require.NotEmpty(t, f.logs)
	dir, ok := strings.CutPrefix(f.logs[0], "testcluster: the files of the cluster are in ")
	require.True(t, ok, f.logs[0])

	return dir
}

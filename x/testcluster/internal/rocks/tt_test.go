//go:build unix

package rocks

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// findTarantool returns an absolute path to Tarantool 3 and its version.
func findTarantool(t *testing.T) (string, string) {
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
	require.NoError(t, err)
	version, _, _ := strings.Cut(string(out), "\n")
	if !regexp.MustCompile(`^Tarantool (Enterprise )?3\.`).MatchString(version) {
		t.Skipf("Tarantool 3 is needed, got %q", version)
	}

	return path, version
}

// TestPrepare_realTT uses a local directory as a registry, so it doesn't need
// the network.
func TestPrepare_realTT(t *testing.T) {
	t.Parallel()

	tarantool, version := findTarantool(t)

	registry := t.TempDir()
	dir := t.TempDir()
	copyFile := func(name, dst string) {
		data, err := os.ReadFile(filepath.Join("testdata", "hello", name))
		require.NoError(t, err)
		text := strings.ReplaceAll(string(data), "@DIR@", registry)
		require.NoError(t, os.WriteFile(filepath.Join(dst, name), []byte(text), 0o644))
	}
	copyFile("hello.lua", registry)
	copyFile("hello-1.0.0-1.rockspec", registry)
	copyFile(manifestName, dir)

	// The name differs from "tarantool", it is a harder case.
	renamed := filepath.Join(t.TempDir(), "tarantool-3")
	require.NoError(t, os.Symlink(tarantool, renamed))

	env := environment{
		path:    os.Getenv("PATH"),
		environ: append(os.Environ(), "TT_REGISTRIES="+registry),
	}
	a := &app{Params: Params{Dir: dir, Tarantool: renamed, Version: version, Logf: t.Logf}, env: env}
	tt, _, err := a.findTT(t.Context())
	if err != nil {
		t.Skipf("tt v3 is needed: %s", err)
	}

	_, err = prepare(t.Context(), a.Params, env)
	require.ErrorContains(t, err, "tt package resolve")

	path, cleanup, err := a.buildPath()
	require.NoError(t, err)
	defer func() { require.NoError(t, cleanup()) }()
	out, err := a.run(t.Context(), path, tt, "package", "index", registry)
	require.NoError(t, err, out)
	out, err = a.run(t.Context(), path, tt, "package", "resolve")
	require.NoError(t, err, out)

	_, err = prepare(t.Context(), a.Params, env)
	require.NoError(t, err)

	cmd := exec.Command(tarantool, "-e", "print(require('hello').greet()) os.exit(0)")
	cmd.Dir = dir
	greeting, err := cmd.CombinedOutput()
	require.NoError(t, err, string(greeting))
	require.Equal(t, "Hello from a rock\n", string(greeting))

	_, err = prepare(t.Context(), a.Params, environment{})
	require.NoError(t, err, "The stamp must match without tt.")

	// It relies on unknown files being kept in .rocks by a build.
	a.Version += " (another)"
	_, err = prepare(t.Context(), a.Params, env)
	require.NoError(t, err)
	require.FileExists(t, a.file(mutexName))

	manifest, err := os.ReadFile(a.file(manifestName))
	require.NoError(t, err)
	stale := strings.Replace(string(manifest), `"1.0.0"`, `">=1.0.0"`, 1)
	require.NoError(t, os.WriteFile(a.file(manifestName), []byte(stale), 0o644))
	_, err = prepare(t.Context(), a.Params, env)
	require.ErrorContains(t, err, "lock is out of date")
}

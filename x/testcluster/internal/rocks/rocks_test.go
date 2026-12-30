//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package rocks

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// envChild turns the test binary into a process that calls Prepare for the
	// given directory.
	envChild = "TNT_TEST_ROCKS_CHILD"

	testTarantool = "/no/such/dir/tarantool"
	testVersion   = "Tarantool 3.8.1-0-g1234567"
	componentText = "\n[components.app]\npath = \".\"\n"
)

func TestMain(m *testing.M) {
	if dir := os.Getenv(envChild); dir != "" {
		params := Params{Dir: dir, Tarantool: testTarantool, Version: testVersion}
		if _, err := Prepare(context.Background(), params); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// fixture is an application with a fake tt.
type fixture struct {
	t      *testing.T
	params Params
	env    environment
	// state is the directory with files of the fake tt.
	state string

	mu   sync.Mutex
	logs []string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()

	f := &fixture{t: t, state: t.TempDir()}
	f.params = Params{
		Dir:       t.TempDir(),
		Tarantool: testTarantool,
		Version:   testVersion,
		Logf: func(format string, args ...any) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.logs = append(f.logs, fmt.Sprintf(format, args...))
		},
	}
	f.env.environ = append(os.Environ(), "FAKE_DIR="+f.state)
	f.useTT("v3")
	f.write(manifestName, pinnedManifest)
	f.write(lockName, "lock 1")

	return f
}

// useTT selects a directory in testdata with tt, an empty name means no tt.
func (f *fixture) useTT(name string) {
	f.t.Helper()

	if name == "" {
		f.env.path = f.state
		return
	}
	dir, err := filepath.Abs(filepath.Join("testdata", name))
	require.NoError(f.t, err)
	f.env.path = dir + ":/usr/bin:/bin"
}

func (f *fixture) write(name, text string) {
	f.t.Helper()
	require.NoError(f.t, os.WriteFile(filepath.Join(f.params.Dir, name), []byte(text), 0o644))
}

// hook sets a shell script to run in the middle of a build.
func (f *fixture) hook(script string) {
	f.t.Helper()
	require.NoError(f.t, os.WriteFile(filepath.Join(f.state, "hook"), []byte(script), 0o644))
}

func (f *fixture) prepare(ctx context.Context) error {
	dir, err := prepare(ctx, f.params, f.env)
	if err == nil {
		assert.Equal(f.t, f.params.Dir, dir)
	}

	return err
}

// builds returns the path to Tarantool for every build.
func (f *fixture) builds() []string {
	f.t.Helper()

	data, err := os.ReadFile(filepath.Join(f.state, "builds"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	require.NoError(f.t, err)

	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

func TestPrepare_buildsOnce(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	require.NoError(t, f.prepare(t.Context()))
	require.Len(t, f.builds(), 1)
	require.Len(t, f.logs, 1)
	require.Contains(t, f.logs[0], "it has no stamp of a finished build")

	data, err := os.ReadFile(filepath.Join(f.params.Dir, stampName))
	require.NoError(t, err)
	require.Contains(t, string(data), `"tt": "Tarantool CLI version 3.0.0-fake, commit: 1234567"`)

	f.useTT("")
	require.NoError(t, f.prepare(t.Context()), "Nothing has changed, tt must not be needed.")
	require.Len(t, f.logs, 1)
}

func TestPrepare_readOnlyHit(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	require.NoError(t, f.prepare(t.Context()))
	require.NoError(t, os.Remove(filepath.Join(f.params.Dir, mutexName)))
	require.NoError(t, f.prepare(t.Context()))
	require.NoFileExists(t, filepath.Join(f.params.Dir, mutexName))
}

func TestPrepare_relativeDir(t *testing.T) {
	f := newFixture(t)
	t.Chdir(filepath.Dir(f.params.Dir))

	params := f.params
	params.Dir = filepath.Base(f.params.Dir)
	params.Logf = nil
	dir, err := prepare(t.Context(), params, f.env)
	require.NoError(t, err)
	require.True(t, filepath.IsAbs(dir))
	require.FileExists(t, filepath.Join(dir, stampName))
}

func TestPrepare_invalidation(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		change func(f *fixture)
		reason string
	}{
		{"manifest", func(f *fixture) {
			f.write(manifestName, pinnedManifest+"\ncheck = \"*\"\n")
		}, "app.manifest.toml has changed"},
		{"lock", func(f *fixture) {
			f.write(lockName, "lock 2")
		}, "app.manifest.lock has changed"},
		{"tarantool", func(f *fixture) {
			f.params.Version = "Tarantool 3.9.0"
		}, `it was built for "Tarantool 3.8.1-0-g1234567", not for "Tarantool 3.9.0"`},
		{"rocks", func(f *fixture) {
			require.NoError(f.t, os.RemoveAll(filepath.Join(f.params.Dir, rocksName)))
		}, "it has no stamp of a finished build"},
		{"rocks without hidden files", func(f *fixture) {
			require.NoError(f.t, os.RemoveAll(filepath.Join(f.params.Dir, rocksName, "share")))
		}, "the installed rocks have changed"},
		{"tt by hand", func(f *fixture) {
			f.write(treeName, "something else")
		}, "the installed rocks have changed"},
		{"broken stamp", func(f *fixture) {
			f.write(stampName, "{")
		}, "its stamp is broken"},
		{"format", func(f *fixture) {
			f.write(stampName, "{}")
		}, "its stamp has another format"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newFixture(t)
			require.NoError(t, f.prepare(t.Context()))
			tc.change(f)

			env := f.env
			f.useTT("")
			err := f.prepare(t.Context())
			require.ErrorContains(t, err, tc.reason)
			require.ErrorContains(t, err, "tt is not found in PATH")
			require.Len(t, f.builds(), 1)

			f.env = env
			require.NoError(t, f.prepare(t.Context()))
			require.Len(t, f.builds(), 2)
			require.Contains(t, f.logs[1], tc.reason)

			require.NoError(t, f.prepare(t.Context()))
			require.Len(t, f.builds(), 2)
		})
	}
}

func TestStamp_diffPlatform(t *testing.T) {
	t.Parallel()

	s := stamp{GOOS: "linux", GOARCH: "amd64", TT: "a"}
	require.Empty(t, s.diff(stamp{GOOS: "linux", GOARCH: "amd64", TT: "b"}))
	require.Equal(t, "it was built for linux/amd64", s.diff(stamp{GOOS: "darwin", GOARCH: "amd64"}))
	require.Equal(t, "it was built for linux/amd64", s.diff(stamp{GOOS: "linux", GOARCH: "arm64"}))
}

func TestPrepare_localSources(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	require.NoError(t, f.prepare(t.Context()))
	f.write(manifestName, pinnedManifest+componentText)
	for range 2 {
		require.NoError(t, f.prepare(t.Context()))
		require.NoFileExists(t, filepath.Join(f.params.Dir, stampName))
	}
	require.Len(t, f.builds(), 3)

	f.useTT("")
	require.ErrorContains(t, f.prepare(t.Context()), reasonSources)
}

func TestPrepare_missingFiles(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	require.NoError(t, os.Remove(filepath.Join(f.params.Dir, lockName)))
	require.ErrorContains(t, f.prepare(t.Context()),
		`has no app.manifest.lock, run "tt package resolve -C `+f.params.Dir+`"`)

	require.NoError(t, os.Remove(filepath.Join(f.params.Dir, manifestName)))
	require.ErrorContains(t, f.prepare(t.Context()), "has no app.manifest.toml")
	require.Empty(t, f.builds())
}

func TestPrepare_noSuitableTT(t *testing.T) {
	t.Parallel()

	for name, expected := range map[string]string{
		"":   "tt is not found in PATH",
		"v2": "(Tarantool CLI version 2.11.0, linux/amd64. commit: 1234567) has no command",
	} {
		f := newFixture(t)
		f.useTT(name)

		err := f.prepare(t.Context())
		require.ErrorContains(t, err, expected)
		require.ErrorContains(t, err, `run "tt package build --locked -C `+f.params.Dir+`"`)
		require.ErrorContains(t, err, "TNT_TEST_TT=off")
		require.NoDirExists(t, filepath.Join(f.params.Dir, rocksName))
	}
}

func TestPrepare_off(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	f.env.mode = modeOff
	require.ErrorContains(t, f.prepare(t.Context()), "does not exist or is empty")

	// Only own files are left.
	require.NoError(t, os.Mkdir(filepath.Join(f.params.Dir, rocksName), 0o755))
	f.write(mutexName, "")
	require.ErrorContains(t, f.prepare(t.Context()), "does not exist or is empty")
	require.Empty(t, f.logs)

	require.NoError(t, os.Mkdir(filepath.Join(f.params.Dir, rocksName, "share"), 0o755))
	require.NoError(t, f.prepare(t.Context()))
	require.Len(t, f.logs, 1)
	require.Contains(t, f.logs[0], "is used as is")
	require.Empty(t, f.builds())
}

func TestPrepare_unknownMode(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	f.env.mode = "on"
	require.EqualError(t, f.prepare(t.Context()), `TNT_TEST_TT="on" is unknown, use "auto" or "off"`)

	f.env.mode = modeAuto
	require.NoError(t, f.prepare(t.Context()))
}

func TestPrepare_failedBuild(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	require.NoError(t, f.prepare(t.Context()))

	f.write(lockName, "lock 2")
	f.hook("echo Something is wrong >&2; exit 3")
	err := f.prepare(t.Context())
	require.ErrorContains(t, err, "exit status 3")
	require.ErrorContains(t, err, "Something is wrong")

	// The old stamp would match again, but .rocks is in an unknown state.
	f.write(lockName, "lock 1")
	f.hook("")
	require.NoError(t, f.prepare(t.Context()))
	require.Len(t, f.builds(), 3)
}

func TestPrepare_cancelKillsChildren(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	// The end of the pipe is reached when all its writers have exited.
	pipe := filepath.Join(f.state, "pipe")
	require.NoError(t, syscall.Mkfifo(pipe, 0o600))
	f.hook(`sleep 100 >"$FAKE_DIR/pipe" & wait`)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	res := make(chan error, 1)
	go func() { res <- f.prepare(ctx) }()
	// It waits for the child to start.
	file, err := os.Open(pipe)
	require.NoError(t, err)
	defer func() { _ = file.Close() }()
	cancel()

	err = <-res
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "interrupted")
	require.NoFileExists(t, filepath.Join(f.params.Dir, stampName))

	closed := make(chan error, 1)
	go func() {
		_, err := io.ReadAll(file)
		closed <- err
	}()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		require.Fail(t, "The child is still alive.")
	}
}

func TestPrepare_waitRespectsContext(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	mutex, err := acquire(t.Context(), filepath.Join(f.params.Dir, mutexName))
	require.NoError(t, err)
	defer func() { require.NoError(t, mutex.Close()) }()

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err = f.prepare(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, f.builds())
}

func TestAcquire_deletedFile(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "dir", "lock")
	first, err := acquire(t.Context(), path)
	require.NoError(t, err)
	require.True(t, isSame(first, path))

	require.NoError(t, os.RemoveAll(filepath.Dir(path)))
	require.False(t, isSame(first, path))
	second, err := acquire(t.Context(), path)
	require.NoError(t, err)
	require.False(t, isSame(first, path))
	require.True(t, isSame(second, path))

	require.NoError(t, first.Close())
	require.NoError(t, second.Close())
}

func TestPrepare_goroutines(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	f.hook("sleep 0.3")

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			assert.NoError(t, f.prepare(t.Context()))
		}()
	}
	wg.Wait()
	require.Len(t, f.builds(), 1)
}

func TestPrepare_processes(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	f.hook("sleep 0.5")
	exe, err := os.Executable()
	require.NoError(t, err)

	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cmd := exec.Command(exe)
			cmd.Env = append(os.Environ(), envChild+"="+f.params.Dir, "FAKE_DIR="+f.state,
				"PATH="+f.env.path, EnvMode+"=")
			out, err := cmd.CombinedOutput()
			assert.NoError(t, err, string(out))
		}()
	}
	wg.Wait()
	require.Len(t, f.builds(), 1)
}

func TestPrepare_tarantoolInPath(t *testing.T) {
	t.Parallel()

	bin := t.TempDir()
	for _, name := range []string{"tarantool", "tarantool-3.8"} {
		// The file is never executed, a link avoids "text file busy".
		require.NoError(t, os.Symlink("/bin/sh", filepath.Join(bin, name)))
	}

	f := newFixture(t)
	f.params.Tarantool = filepath.Join(bin, "tarantool")
	require.NoError(t, f.prepare(t.Context()))
	require.Equal(t, []string{f.params.Tarantool}, f.builds())

	f = newFixture(t)
	f.params.Tarantool = filepath.Join(bin, "tarantool-3.8")
	f.hook(`readlink "$(command -v tarantool)" >"$FAKE_DIR/target"`)
	require.NoError(t, f.prepare(t.Context()))

	target, err := os.ReadFile(filepath.Join(f.state, "target"))
	require.NoError(t, err)
	require.Equal(t, f.params.Tarantool, strings.TrimSpace(string(target)))
	require.Len(t, f.builds(), 1)
	require.Equal(t, "tarantool", filepath.Base(f.builds()[0]))
	require.NoDirExists(t, filepath.Dir(f.builds()[0]), "The temporary directory must be deleted.")
}

func TestApp_command(t *testing.T) {
	t.Parallel()

	a := &app{Params: Params{Dir: "/a/it's here"}}
	require.Equal(t, `tt package resolve -C '/a/it'\''s here'`, a.command("resolve"))
}

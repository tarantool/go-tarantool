package workdir_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/workdir"
)

// envStress turns the test binary into a process that creates and removes
// clusters, see TestNew_parallelProcesses.
const envStress = "TNT_TEST_WORKDIR_STRESS"

func TestMain(m *testing.M) {
	if os.Getenv(envStress) != "" {
		if err := stress(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func setRoot(t *testing.T) string {
	t.Helper()

	root := filepath.Join(t.TempDir(), "root")
	t.Setenv(workdir.EnvRoot, root)

	return root
}

func create(t *testing.T, pkg, test string) *workdir.Workdir {
	t.Helper()

	w, err := workdir.New(pkg, test)
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(w.Sockets) })

	return w
}

func TestSanitize(t *testing.T) {
	cases := []struct {
		name, expected string
	}{
		{"TestA", "TestA"},
		{"TestA/sub_test/#01", "TestA/sub_test/#01"},
		{"github.com/tarantool/go-tarantool/v3", "github.com/tarantool/go-tarantool/v3"},
		{"", "_"},
		{"/", "_"},
		{".", "_"},
		{"..", "_."},
		{"../../etc", "_./_./etc"},
		{"TestA/../../b", "TestA/_./_./b"},
		{"/etc/passwd", "etc/passwd"},
		{"a//b/", "a/b"},
		{"TestA/.hidden", "TestA/_hidden"},
		{`a":<>|*?b`, "a_______b"},
		{"a\r\n\x00\tb", "a____b"},
		{`C:\dir`, "C__dir"},
		{"{{1_2}_3}", "__1_2__3_"},
		{"тест/имя", "тест/имя"},
		{strings.Repeat("a", 300) + "/b", strings.Repeat("a", 128) + "/b"},
		{"a" + strings.Repeat("я", 100), "a" + strings.Repeat("я", 63)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expected, workdir.Sanitize(tc.name))
		})
	}
}

func FuzzSanitize(f *testing.F) {
	for _, seed := range []string{"TestA/b", "../..", "/\x00", "a\xff/.", strings.Repeat("я", 99)} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, name string) {
		res := workdir.Sanitize(name)

		require.True(t, filepath.IsLocal(res), res)
		require.Equal(t, filepath.ToSlash(filepath.Clean(res)), res)
		require.NotEqual(t, ".", res)
		require.False(t, strings.ContainsAny(res, "\":<>|*?\r\n\\\x00{}"), res)
		require.True(t, utf8.ValidString(res), res)
		require.Equal(t, res, workdir.Sanitize(res), "The result must be stable.")
	})
}

func TestNew_layout(t *testing.T) {
	root := setRoot(t)

	w := create(t, "x/pool", "TestA/sub:1")
	require.Equal(t, filepath.Join(root, "x", "pool", "TestA", "sub_1"), w.Path)
	require.DirExists(t, w.Path)

	require.DirExists(t, w.Sockets)
	require.Equal(t, filepath.Clean(os.TempDir()), filepath.Dir(w.Sockets))
	entries, err := os.ReadDir(w.Sockets)
	require.NoError(t, err)
	require.Empty(t, entries)

	visible, err := filepath.Glob(filepath.Join(w.Path, "[^.]*"))
	require.NoError(t, err)
	require.Empty(t, visible)
}

func TestNew_defaultRoot(t *testing.T) {
	t.Setenv(workdir.EnvRoot, "")
	t.Setenv("TMPDIR", t.TempDir())

	w := create(t, "pkg", "TestA")
	rel, err := filepath.Rel(os.TempDir(), w.Path)
	require.NoError(t, err)
	require.True(t, filepath.IsLocal(rel), rel)
	require.Equal(t, filepath.Join("pkg", "TestA"),
		strings.SplitN(rel, string(filepath.Separator), 2)[1])
}

func TestNew_relativeRoot(t *testing.T) {
	cwd := t.TempDir()
	t.Chdir(cwd)
	t.Setenv(workdir.EnvRoot, "artifacts")

	w := create(t, "pkg", "TestA")
	require.True(t, filepath.IsAbs(w.Path))

	actual, err := os.Stat(w.Path)
	require.NoError(t, err)
	expected, err := os.Stat(filepath.Join(cwd, "artifacts", "pkg", "TestA"))
	require.NoError(t, err)
	require.True(t, os.SameFile(expected, actual))

	t.Chdir(t.TempDir())
	require.NoError(t, w.Remove(false))
	require.NoDirExists(t, filepath.Join(cwd, "artifacts", "pkg"))
}

func TestNew_unusableRoot(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, 0o644))
	t.Setenv(workdir.EnvRoot, file)

	_, err := workdir.New("pkg", "TestA")
	require.ErrorContains(t, err, "create a root for cluster directories")
}

func TestNew_addsSuffix(t *testing.T) {
	root := setRoot(t)
	pkg := filepath.Join(root, "pkg")

	require.Equal(t, filepath.Join(pkg, "a_b"), create(t, "pkg", "a:b").Path)
	require.Equal(t, filepath.Join(pkg, "a_b-2"), create(t, "pkg", "a*b").Path)
	require.Equal(t, filepath.Join(pkg, "a_b-3"), create(t, "pkg", "a_b").Path)

	// An unknown directory is not reused, even if it is empty.
	require.NoError(t, os.Mkdir(filepath.Join(pkg, "TestB"), 0o755))
	require.Equal(t, filepath.Join(pkg, "TestB-2"), create(t, "pkg", "TestB").Path)
}

func TestNew_doesNotNestClusters(t *testing.T) {
	root := setRoot(t)
	pkg := filepath.Join(root, "pkg")

	outer := create(t, "pkg", "TestA")
	first := create(t, "pkg", "TestA/sub")
	second := create(t, "pkg", "TestA/sub")
	require.Equal(t, filepath.Join(pkg, "TestA"), outer.Path)
	require.Equal(t, filepath.Join(pkg, "TestA-2", "sub"), first.Path)
	require.Equal(t, filepath.Join(pkg, "TestA-2", "sub-2"), second.Path)

	// A parent of clusters is not reused as a cluster directory.
	require.Equal(t, filepath.Join(pkg, "TestA-3"), create(t, "pkg", "TestA").Path)

	require.NoError(t, outer.Remove(false))
	require.NoDirExists(t, outer.Path)
	require.DirExists(t, first.Path)
	require.DirExists(t, second.Path)
}

func TestRemove(t *testing.T) {
	root := setRoot(t)

	w := create(t, "x/pool", "TestA/sub")
	data := filepath.Join(w.Path, "a", "snap")
	require.NoError(t, os.MkdirAll(data, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(data, "0.snap"), []byte("data"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(w.Sockets, "a.sock"), nil, 0o644))

	require.NoError(t, w.Remove(false))
	require.NoDirExists(t, w.Sockets)

	entries, err := os.ReadDir(root)
	require.NoError(t, err, "The root must be left.")
	require.Empty(t, entries)

	require.NoError(t, w.Remove(false), "The second call must be a no-op.")
}

func TestRemove_keep(t *testing.T) {
	setRoot(t)

	w := create(t, "pkg", "TestA")
	file := filepath.Join(w.Path, "config.yaml")
	require.NoError(t, os.WriteFile(file, nil, 0o644))

	require.NoError(t, w.Remove(true))
	require.NoDirExists(t, w.Sockets)
	require.FileExists(t, file)

	require.NoError(t, w.Remove(false))
	require.NoDirExists(t, w.Path)
}

func TestRemove_leavesNeighbours(t *testing.T) {
	setRoot(t)

	first := create(t, "pkg", "TestA/one")
	second := create(t, "pkg", "TestA/two")

	require.NoError(t, first.Remove(false))
	require.NoDirExists(t, first.Path)
	require.DirExists(t, second.Path)

	require.NoError(t, second.Remove(false))
	require.NoDirExists(t, filepath.Dir(second.Path))
}

func TestRemove_doesNotTouchNewOwner(t *testing.T) {
	setRoot(t)

	first := create(t, "pkg", "TestA")
	require.NoError(t, first.Remove(false))

	second := create(t, "pkg", "TestA")
	require.Equal(t, first.Path, second.Path)

	require.NoError(t, first.Remove(false))
	require.DirExists(t, second.Path)
}

func TestRemove_directoryIsAlreadyDeleted(t *testing.T) {
	root := setRoot(t)

	w := create(t, "pkg", "TestA/sub")
	require.NoError(t, os.RemoveAll(filepath.Join(root, "pkg")))
	require.NoError(t, w.Remove(false))
}

// stress creates and removes clusters with conflicting names in several
// goroutines. Every cluster checks that nobody else uses or deletes its
// directory.
func stress() error {
	const (
		workers    = 4
		iterations = 100
	)
	names := []string{"TestA", "TestA/sub", "TestA/sub/leaf", "TestA/other"}

	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range iterations {
				if errs[i] = useCluster(names[(i+j)%len(names)]); errs[i] != nil {
					return
				}
			}
		}()
	}
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			return err
		}
	}

	return nil
}

func useCluster(name string) error {
	w, err := workdir.New("pkg", name)
	if err != nil {
		return err
	}

	// Mkdir fails if another cluster has got the same directory.
	data := filepath.Join(w.Path, "data")
	if err := os.Mkdir(data, 0o755); err != nil {
		return err
	}
	file := filepath.Join(data, "file")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		return err
	}
	// Give the others a chance to delete it with their directories.
	for range 50 {
		if _, err := os.Stat(file); err != nil {
			return err
		}
	}

	return w.Remove(false)
}

func TestNew_parallelProcesses(t *testing.T) {
	const processes = 4

	root := setRoot(t)
	exe, err := os.Executable()
	require.NoError(t, err)

	var wg sync.WaitGroup
	for range processes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cmd := exec.Command(exe)
			cmd.Env = append(os.Environ(), envStress+"=1")
			out, err := cmd.CombinedOutput()
			assert.NoError(t, err, string(out))
		}()
	}
	wg.Wait()

	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Empty(t, entries, "All directories must be removed.")
}

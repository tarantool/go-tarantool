// Package workdir manages the directories of a test cluster.
package workdir

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// EnvRoot is the environment variable with the root for cluster directories.
// CI uploads what is left there: only directories of failed tests.
const EnvRoot = "TNT_TEST_ARTIFACTS"

const (
	// marker is a file that makes a directory the property of one cluster.
	// Without it, a directory is only a parent of cluster directories. The
	// name is hidden: actions/upload-artifact skips such files by default.
	marker = ".testcluster"
	// maxName is the limit for one component of a path in bytes. File systems
	// allow 255, the rest is left for a suffix.
	maxName = 128
	// maxAttempts limits the number of names to try for one directory.
	maxAttempts = 10000
	dirPerm     = 0o755
)

// Workdir is a pair of directories of one cluster. Its methods are not safe
// for concurrent use.
type Workdir struct {
	// Path is the cluster directory: <root>/<package>/<test>.
	Path string
	// Sockets is a separate directory with a short path, since a path to a
	// unix socket is limited to about 100 bytes.
	Sockets string

	root    string
	removed bool
}

// New creates directories for a cluster. The root is EnvRoot or, if it is not
// set, a directory in os.TempDir(). A directory left by another run or used by
// another cluster is never reused: a numeric suffix is added.
//
// The directories are empty, except for a hidden marker file in Path. It
// prevents nesting of clusters: while the directory of a test exists, a cluster
// of its subtest gets <test>-2/<subtest>, not a directory inside of <test>. So
// a cluster can be removed without affecting the others.
//
// All paths are absolute. It is safe to call New from parallel processes with
// the same root.
func New(pkg, test string) (*Workdir, error) {
	root, err := makeRoot()
	if err != nil {
		return nil, fmt.Errorf("create a root for cluster directories: %w", err)
	}

	path, err := claim(root, Sanitize(pkg)+"/"+Sanitize(test))
	if err != nil {
		return nil, fmt.Errorf("create a cluster directory: %w", err)
	}
	w := &Workdir{Path: path, root: root}

	w.Sockets, err = makeSockets()
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("create a directory for sockets: %w", err), w.Remove(false))
	}

	return w, nil
}

// Sanitize turns a test name into a relative path that is valid for
// actions/upload-artifact and cannot escape the root. Subtests become
// subdirectories.
//
// Forbidden and control characters are replaced with underscores. So are
// braces, since Tarantool expands {{ name }} in paths, and a leading dot of
// a component: it covers ".." and hidden directories, which are not uploaded
// by default. Empty components are dropped, long ones are truncated. Different
// names may give the same result.
func Sanitize(name string) string {
	var parts []string
	for part := range strings.SplitSeq(name, "/") {
		if part == "" {
			continue
		}

		part = strings.Map(func(r rune) rune {
			if unicode.IsControl(r) || strings.ContainsRune(`":<>|*?\{}`, r) {
				return '_'
			}
			return r
		}, part)
		if part[0] == '.' {
			part = "_" + part[1:]
		}
		parts = append(parts, truncate(part, maxName))
	}

	if len(parts) == 0 {
		return "_"
	}

	return strings.Join(parts, "/")
}

// Remove deletes the sockets and, if keep is false, the cluster directory
// with the parents that became empty, up to the root. The root itself is left.
// It is a no-op for a directory that is already deleted.
func (w *Workdir) Remove(keep bool) error {
	var errs []error

	if w.Sockets != "" {
		errs = append(errs, os.RemoveAll(w.Sockets))
	}

	// The path may already belong to another cluster after a removal.
	if !keep && !w.removed {
		err := release(w.root, w.Path)
		w.removed = err == nil
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}

// truncate cuts a string to at most limit bytes without splitting a character.
func truncate(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	for !utf8.RuneStart(s[limit]) {
		limit--
	}

	return s[:limit]
}

func makeRoot() (string, error) {
	perm := fs.FileMode(dirPerm)
	root := os.Getenv(EnvRoot)
	if root == "" {
		// The directory for temporary files is often shared between users.
		root = filepath.Join(os.TempDir(), fmt.Sprintf("testcluster-%d", os.Getuid()))
		perm = 0o700
	}

	root, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}

	return root, os.MkdirAll(root, perm)
}

func makeSockets() (string, error) {
	tmp, err := filepath.Abs(os.TempDir())
	if err != nil {
		return "", err
	}

	return os.MkdirTemp(tmp, "tc-")
}

// claim creates a directory for one cluster at the relative path or, if it is
// taken, at the same path with suffixes.
func claim(root, rel string) (string, error) {
	names := strings.Split(rel, "/")
	parts := slices.Clone(names)
	suffixes := make([]int, len(names))

	for range maxAttempts {
		taken, err := tryClaim(root, parts)
		if errors.Is(err, fs.ErrNotExist) {
			// A parent became empty and was deleted by a concurrent cluster.
			continue
		}
		if err != nil {
			return "", err
		}
		if taken < 0 {
			return filepath.Join(root, filepath.Join(parts...)), nil
		}

		suffixes[taken]++
		parts[taken] = fmt.Sprintf("%s-%d", names[taken], suffixes[taken]+1)
		// It is a new parent, so the names under it are free again.
		copy(parts[taken+1:], names[taken+1:])
		clear(suffixes[taken+1:])
	}

	return "", fmt.Errorf("no free name for %q in %q after %d attempts", rel, root, maxAttempts)
}

// tryClaim creates the directory and returns -1, or returns the index of
// the path component that is taken. An fs.ErrNotExist error means that
// the attempt should be repeated.
//
// Two clusters may want nested directories at the same time, and there is no
// atomic operation for that. So each side first makes itself visible and only
// then looks for the other one: the outer cluster creates its marker and then
// lists its directory, the inner one creates its directory and then checks
// the markers above. At least one of them notices the conflict and retreats. An
// empty directory of the retreating cluster may be visible for a moment.
func tryClaim(root string, parts []string) (int, error) {
	last := len(parts) - 1

	path := root
	parents := make([]string, 0, last)
	for i, part := range parts[:last] {
		path = filepath.Join(path, part)
		if err := os.Mkdir(path, dirPerm); err != nil && !errors.Is(err, fs.ErrExist) {
			return 0, err
		}
		if marked, err := isMarked(path); marked || err != nil {
			return i, err
		}
		parents = append(parents, path)
	}

	path = filepath.Join(path, parts[last])
	if err := os.Mkdir(path, dirPerm); errors.Is(err, fs.ErrExist) {
		return last, nil
	} else if err != nil {
		return 0, err
	}
	if err := mark(path); errors.Is(err, fs.ErrExist) {
		// The directory was deleted as an empty parent and created again by
		// another cluster.
		return last, nil
	} else if err != nil {
		return 0, err
	}

	entries, err := os.ReadDir(path)
	if err != nil {
		return 0, err
	}
	if len(entries) > 1 {
		return last, retreat(root, path)
	}

	for i, parent := range parents {
		marked, err := isMarked(parent)
		if err != nil {
			return 0, err
		}
		if marked {
			return i, retreat(root, path)
		}
	}

	// If a parent was a cluster directory and has just been removed, this
	// directory could be removed with it.
	if marked, err := isMarked(path); err != nil {
		return 0, err
	} else if !marked {
		return 0, fs.ErrNotExist
	}

	return -1, nil
}

func mark(dir string) error {
	file, err := os.OpenFile(filepath.Join(dir, marker), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}

	return file.Close()
}

func isMarked(dir string) (bool, error) {
	_, err := os.Lstat(filepath.Join(dir, marker))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}

	return err == nil, err
}

// retreat gives up a directory that has just been claimed.
func retreat(root, path string) error {
	err := os.Remove(filepath.Join(path, marker))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	prune(root, path)

	return nil
}

// release deletes a cluster directory. The marker is deleted after the rest of
// the content, tryClaim relies on it.
func release(root, path string) error {
	entries, err := os.ReadDir(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}

	var errs []error
	for _, entry := range entries {
		if entry.Name() != marker {
			errs = append(errs, os.RemoveAll(filepath.Join(path, entry.Name())))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}

	return retreat(root, path)
}

// prune deletes the directory and its parents up to the root while they are
// empty. Deletion of a directory is atomic and fails if it is not empty, so
// directories of other clusters are not affected.
func prune(root, path string) {
	for dir := path; dir != root; dir = filepath.Dir(dir) {
		if err := os.Remove(dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return
		}
	}
}

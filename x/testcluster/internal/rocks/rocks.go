// Package rocks installs Lua dependencies of a test application with tt.
package rocks

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// EnvMode is the environment variable that tells whether tt may be called:
// "auto" (the default) or "off".
const EnvMode = "TNT_TEST_TT"

const (
	modeAuto = "auto"
	modeOff  = "off"

	manifestName = "app.manifest.toml"
	lockName     = "app.manifest.lock"
	rocksName    = ".rocks"
	// treeName is the list of installed rocks that tt keeps up to date.
	treeName = rocksName + "/share/tarantool/rocks/manifest"

	// The own files are inside of .rocks: it is ignored by git, cached in CI
	// as a whole, and a build does not delete unknown files in it.
	ownPrefix = ".testcluster"
	stampName = rocksName + "/" + ownPrefix + ".json"
	mutexName = rocksName + "/" + ownPrefix + ".lock"

	dirPerm  = 0o755
	filePerm = 0o644
)

// oldVersionRe matches the versions of Tarantool before 3.0.
var oldVersionRe = regexp.MustCompile(`^Tarantool (Enterprise )?[12]\.`)

// Params are the parameters of Prepare.
type Params struct {
	// Dir is the directory with app.manifest.toml.
	Dir string
	// Tarantool is an absolute path to the Tarantool binary. Its file name may
	// differ from "tarantool".
	Tarantool string
	// Version is the version as Tarantool prints it.
	Version string
	// Logf gets warnings and messages about builds. It may be nil.
	Logf func(format string, args ...any)
}

// IsOff tells whether the "off" mode is set.
func IsOff() bool {
	return os.Getenv(EnvMode) == modeOff
}

// environment is the part of the process environment that Prepare depends on.
type environment struct {
	mode    string
	path    string
	environ []string
}

// app is an application to prepare.
type app struct {
	Params

	env environment
}

// Prepare makes sure that Dir/.rocks matches app.manifest.lock and returns the
// absolute path of Dir. The mode is taken from EnvMode.
//
// The "auto" mode needs Tarantool 3.0 or newer, as tt v3 does. A stamp in
// .rocks tells what it was built from. While it matches, tt is not called and
// may be absent. Otherwise, tt v3 from PATH builds the package. The stamp does
// not cover the sources of components and path dependencies, so manifests with
// them are built on every call, see isPinned. The lock file is never updated.
//
// In the "off" mode, tt is never called and .rocks is used as is. The manifest
// and the lock file are not needed then.
//
// It is safe to call Prepare from parallel processes. A build that replaces
// .rocks doesn't wait for the clusters that use it.
func Prepare(ctx context.Context, params Params) (string, error) {
	return prepare(ctx, params, environment{
		mode:    os.Getenv(EnvMode),
		path:    os.Getenv("PATH"),
		environ: os.Environ(),
	})
}

func prepare(ctx context.Context, params Params, env environment) (string, error) {
	dir, err := filepath.Abs(params.Dir)
	if err != nil {
		return "", err
	}
	params.Dir = dir
	if params.Logf == nil {
		params.Logf = func(string, ...any) {}
	}

	a := &app{Params: params, env: env}
	switch env.mode {
	case "", modeAuto:
		err = a.auto(ctx)
	case modeOff:
		err = a.off()
	default:
		err = fmt.Errorf("%s=%q is unknown, use %q or %q", EnvMode, env.mode, modeAuto, modeOff)
	}
	if err != nil {
		return "", err
	}

	return dir, nil
}

// off checks that there is something to use.
func (a *app) off() error {
	path := a.file(rocksName)

	entries, err := os.ReadDir(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for _, entry := range entries {
		// The own files are left by a build that failed at the very beginning.
		if !strings.HasPrefix(entry.Name(), ownPrefix) {
			a.Logf("%s=%s: %s is used as is, versions of the rocks are not checked",
				EnvMode, modeOff, path)
			return nil
		}
	}

	return fmt.Errorf("%s does not exist or is empty, and %s=%s forbids building it: "+
		"run %q", path, EnvMode, modeOff, a.command("build --locked"))
}

func (a *app) auto(ctx context.Context) error {
	// tt v3 does not support it, but does not refuse to build either.
	if oldVersionRe.MatchString(a.Version) {
		return fmt.Errorf("tt v3 packages need Tarantool 3.0 or newer, got %q: install the modules "+
			"in another way, for example with \"tt rocks install\" of tt v2, and set %s=%s to use "+
			"%s as is", a.Version, EnvMode, modeOff, a.file(rocksName))
	}

	// The first check needs neither tt nor write access to the directory.
	_, reason, err := a.check()
	if err != nil || reason == "" {
		return err
	}

	tt, version, err := a.findTT(ctx)
	if ctx.Err() != nil {
		return ctx.Err()
	} else if err != nil {
		return fmt.Errorf("%s must be built: %s, but %w; install tt v3 and repeat, or run %q "+
			"and set %s=%s to use the result without checks", a.file(rocksName), reason, err,
			a.command("build --locked"), EnvMode, modeOff)
	}

	mutex, err := acquire(ctx, a.file(mutexName))
	if err != nil {
		return fmt.Errorf("wait for another build of %s: %w", a.Dir, err)
	}
	defer func() { _ = mutex.Close() }()

	// Another process could have built it in the meantime.
	current, reason, err := a.check()
	if err != nil || reason == "" {
		return err
	}

	start := time.Now()
	// An interrupted build must not look like a finished one.
	if err := os.Remove(a.file(stampName)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := a.build(ctx, tt); err != nil {
		return err
	}
	if reason != reasonSources {
		current.TT = version
		if err := a.writeStamp(current); err != nil {
			return fmt.Errorf("write a stamp of the build: %w", err)
		}
	}
	a.Logf("building %s took %s: %s", a.file(rocksName),
		time.Since(start).Round(time.Millisecond), reason)

	return nil
}

// build runs tt in the directory of the application.
func (a *app) build(ctx context.Context, tt string) (err error) {
	path, cleanup, err := a.buildPath()
	if err != nil {
		return fmt.Errorf("make Tarantool available to tt: %w", err)
	}
	defer func() { err = errors.Join(err, cleanup()) }()

	out, err := a.run(ctx, path, tt, "package", "build", "--locked")
	if err != nil {
		return fmt.Errorf("%q in %s: %w\n%s", "tt package build --locked", a.Dir, err, out)
	}

	return nil
}

// buildPath returns the value of PATH where the first "tarantool" is the
// binary of the tests: tt takes the version for native modules from there. A
// Tarantool installed into the project with tt binary is still preferred by tt.
func (a *app) buildPath() (string, func() error, error) {
	const name = "tarantool"

	nop := func() error { return nil }
	if lookPath(a.env.path, name) == a.Tarantool {
		return a.env.path, nop, nil
	}

	dir := filepath.Dir(a.Tarantool)
	if filepath.Base(a.Tarantool) == name {
		return joinPath(dir, a.env.path), nop, nil
	}

	dir, err := os.MkdirTemp("", "tc-tarantool-")
	if err != nil {
		return "", nil, err
	}
	cleanup := func() error { return os.RemoveAll(dir) }
	if err := os.Symlink(a.Tarantool, filepath.Join(dir, name)); err != nil {
		return "", nil, errors.Join(err, cleanup())
	}

	return joinPath(dir, a.env.path), cleanup, nil
}

// findTT returns the path to tt v3 and its version. The version is only
// informational: a build of tt may not know it, so the command is probed.
func (a *app) findTT(ctx context.Context) (string, string, error) {
	tt := lookPath(a.env.path, "tt")
	if tt == "" {
		return "", "", errors.New("tt is not found in PATH")
	}

	out, _ := a.run(ctx, a.env.path, tt, "version")
	version, _, _ := strings.Cut(out, "\n")

	out, err := a.run(ctx, a.env.path, tt, "package", "build", "--help")
	if err != nil || !strings.Contains(out, "--locked") {
		return "", "", fmt.Errorf("%s (%s) has no command %q, it is not tt v3",
			tt, version, "tt package build --locked")
	}

	return tt, version, nil
}

// file returns the path to a file of the application.
func (a *app) file(name string) string {
	return filepath.Join(a.Dir, filepath.FromSlash(name))
}

// command returns a tt package command for a user to run from any directory.
func (a *app) command(args string) string {
	dir := a.Dir
	if strings.ContainsAny(dir, " \t'\"$&()*;<>?[\\]`{|}~#!") {
		dir = "'" + strings.ReplaceAll(dir, "'", `'\''`) + "'"
	}

	return "tt package " + args + " -C " + dir
}

// joinPath adds a directory to the beginning of a PATH value.
func joinPath(dir, path string) string {
	if path == "" {
		return dir
	}

	return dir + string(filepath.ListSeparator) + path
}

// lookPath is exec.LookPath for the given value of PATH. Relative directories
// are skipped, since tt runs in another directory. It returns an empty string
// if there is no such program.
func lookPath(path, name string) string {
	for _, dir := range filepath.SplitList(path) {
		if !filepath.IsAbs(dir) {
			continue
		}
		if file, err := exec.LookPath(filepath.Join(dir, name)); err == nil {
			return file
		}
	}

	return ""
}

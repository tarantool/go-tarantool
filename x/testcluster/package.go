package testcluster

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"

	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/rocks"
)

// Package returns an App in a directory with app.manifest.toml, the manifest of
// a tt v3 package, and with app.manifest.lock next to it. The dependencies are
// installed into .rocks there by "tt package build --locked". A relative path is
// relative to the current directory, as in Dir.
//
// A build takes several seconds even if everything is installed, so it is
// skipped while the manifest, the lock file, the installed modules and the
// version of Tarantool are the same. Then tt is not needed at all: for example,
// CI may restore .rocks from a cache, with the hidden files in it. A manifest
// with components, hooks or path dependencies is built once per test binary,
// since its sources may have changed. Do not run several test binaries with
// such a package at the same time. One test binary can't use a directory with
// different versions of Tarantool.
//
// tt v3 supports only Tarantool 3.0 and newer, so it is an error to use Package
// with an older one. The exception is the "off" mode, see below.
//
// The lock file is never changed: a stale or a missing one is an error, run "tt
// package resolve" to update it. If a build is needed and there is no tt v3 in
// PATH, that is an error too, the test is not skipped.
//
// The TNT_TEST_TT environment variable is "auto" by default. With "off" tt is
// never called: .rocks is used as is, no matter how it was installed, and the
// versions are not checked.
//
// Modules that are deleted from the manifest stay in .rocks. Delete the
// directory to check that nothing depends on them.
func Package(dir string) App {
	return AppFunc(func(ctx context.Context, env Env) (string, error) {
		return packages.prepare(ctx, rocks.Params{
			Dir:       dir,
			Tarantool: env.Tarantool,
			Version:   env.Version,
			Logf:      env.Logf,
		})
	})
}

// packages are the packages that this process has prepared.
var packages = packageCache{done: map[string]string{}}

// packageCache prevents repeated builds: they would replace .rocks of the
// clusters that are already running.
type packageCache struct {
	mu sync.Mutex
	// done has versions of Tarantool by directories.
	done map[string]string
}

func (c *packageCache) prepare(ctx context.Context, params rocks.Params) (string, error) {
	dir, err := filepath.Abs(params.Dir)
	if err != nil {
		return "", err
	}
	params.Dir = dir

	// Different packages are not worth separate locks: a build is rare.
	c.mu.Lock()
	defer c.mu.Unlock()

	if version, ok := c.done[dir]; ok && !rocks.IsOff() {
		if version != params.Version {
			return "", fmt.Errorf("the modules in %s are already used with %q in this test binary, "+
				"%q needs another directory", dir, version, params.Version)
		}
		return dir, nil
	}

	// A failure is not remembered: it may be caused by the context.
	if _, err := rocks.Prepare(ctx, params); err != nil {
		return "", err
	}
	c.done[dir] = params.Version

	return dir, nil
}

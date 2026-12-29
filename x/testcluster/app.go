package testcluster

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
)

// rocksDir is a directory with Lua modules. Tarantool looks for it in the
// working directory and in all its parents.
const rocksDir = ".rocks"

// App is a source of the Lua code that instances run.
type App interface {
	// Prepare returns a directory with Lua code and, if there are
	// dependencies, with .rocks. It is called once per cluster, from Start, but
	// see Modules for the ones there. The
	// cluster uses the directory in place and does not change it.
	Prepare(ctx context.Context, env Env) (dir string, err error)
}

// Env is what an App may need to prepare the code.
type Env struct {
	// Tarantool is an absolute path to Tarantool. For Spec.App it is the one of
	// the first instance.
	Tarantool string
	// Version is its version as it prints it, for example
	// "Tarantool 3.8.1-0-ge643f88a5e0c".
	Version string
	// Logf writes to the log of the test. It is never nil, but the messages are
	// lost if the cluster is created by New.
	Logf func(format string, args ...any)
}

// AppFunc is a function that implements App. It is a way to build or to
// download an application. See Package for the applications of tt v3.
type AppFunc func(ctx context.Context, env Env) (dir string, err error)

// Prepare calls the function.
func (f AppFunc) Prepare(ctx context.Context, env Env) (string, error) {
	return f(ctx, env)
}

// Dir returns an App that is already prepared in a directory. A relative path
// is relative to the current directory: it is the directory of the package for
// a test.
func Dir(path string) App {
	return AppFunc(func(context.Context, Env) (string, error) {
		return path, nil
	})
}

// prepareApp returns an absolute path to the directory of the application or
// an empty string if there is no application.
func prepareApp(ctx context.Context, app App, env Env) (string, error) {
	if app == nil {
		return "", nil
	}

	dir, err := app.Prepare(ctx, env)
	if err != nil {
		return "", fmt.Errorf("failed to prepare the application: %w", err)
	}

	dir, err = filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("failed to find the application: %w", err)
	}

	info, err := os.Stat(dir)
	if err != nil {
		return "", fmt.Errorf("failed to find the application: %w", err)
	}

	if !info.IsDir() {
		return "", fmt.Errorf("the application %s is not a directory", dir)
	}

	return dir, nil
}

// linkRocks makes .rocks of the application, if there is one, visible for the
// instances that work in dir or below.
func linkRocks(appDir, dir string) error {
	rocks := filepath.Join(appDir, rocksDir)
	if _, err := os.Stat(rocks); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return fmt.Errorf("failed to find the dependencies: %w", err)
	}

	if err := os.Symlink(rocks, filepath.Join(dir, rocksDir)); err != nil {
		return fmt.Errorf("failed to link the dependencies: %w", err)
	}

	return nil
}

// appEnv describes Tarantool of an instance for an App.
func (c *Cluster) appEnv(i *Instance) Env {
	return Env{Tarantool: i.binary, Version: i.version.text, Logf: c.logf}
}

package testcluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
)

// Modules are Lua modules for some versions of Tarantool, see Spec.Modules.
type Modules struct {
	// Since is the oldest version of Tarantool the modules are for, for example
	// "2.11". They are also used for the newer ones up to the next Since.
	Since string
	// From is the source of the modules: Package, Dir or AppFunc. Only .rocks
	// from its directory is used, and it must exist.
	//
	// It is prepared once for each version of Tarantool in the cluster, and Env
	// describes that version.
	From App
}

var sinceRe = regexp.MustCompile(`^(\d{1,4})\.(\d{1,4})$`)

// parseSince returns the major and the minor version.
func parseSince(since string) (int, int, error) {
	match := sinceRe.FindStringSubmatch(since)
	if match == nil {
		return 0, 0, fmt.Errorf("the version %q must look like \"3.0\"", since)
	}

	// The expression allows only short numbers.
	major, _ := strconv.Atoi(match[1])
	minor, _ := strconv.Atoi(match[2])

	return major, minor, nil
}

func validateModules(modules []Modules) error {
	known := map[[2]int]bool{}

	for idx, m := range modules {
		major, minor, err := parseSince(m.Since)
		if err != nil {
			return fmt.Errorf("Modules[%d].Since: %w", idx, err)
		}
		if known[[2]int{major, minor}] {
			return fmt.Errorf("Modules[%d].Since: the version %q is repeated", idx, m.Since)
		}
		known[[2]int{major, minor}] = true

		if m.From == nil {
			return fmt.Errorf("Modules[%d].From is not set", idx)
		}
	}

	return nil
}

// chooseModules returns the source with the newest suitable Since.
func chooseModules(modules []Modules, v version) (App, error) {
	var (
		res                  App
		bestMajor, bestMinor int
	)

	for _, m := range modules {
		major, minor, err := parseSince(m.Since)
		if err != nil {
			return nil, err
		}
		if !v.isAtLeast(major, minor) {
			continue
		}
		if res == nil || major > bestMajor || major == bestMajor && minor > bestMinor {
			res, bestMajor, bestMinor = m.From, major, minor
		}
	}

	if res == nil {
		return nil, fmt.Errorf("there are no Modules for %q: all the versions in Since are newer",
			v.text)
	}

	return res, nil
}

// linkModules makes the modules visible for the instances: each one gets .rocks
// for its version of Tarantool.
func (c *Cluster) linkModules(ctx context.Context, appDir string) error {
	if len(c.modules) == 0 {
		return nil
	}

	if appDir != "" {
		// It would take precedence over the modules for some of the scripts.
		if _, err := os.Stat(filepath.Join(appDir, rocksDir)); err == nil {
			return fmt.Errorf("Modules are set, but the application %s has its own %s: "+
				"delete it or move it to another directory", appDir, rocksDir)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("failed to find the dependencies: %w", err)
		}
	}

	// prepared are the directories by versions.
	prepared := map[string]string{}

	for _, i := range c.instances {
		dir, ok := prepared[i.version.text]
		if !ok {
			source, err := chooseModules(c.modules, i.version)
			if err != nil {
				return err
			}

			dir, err = prepareApp(ctx, source, c.appEnv(i))
			if err != nil {
				return fmt.Errorf("Modules for %q: %w", i.version.text, err)
			}
			if _, err := os.Stat(filepath.Join(dir, rocksDir)); err != nil {
				return fmt.Errorf("Modules for %q are not installed: %w", i.version.text, err)
			}
			prepared[i.version.text] = dir
		}

		if err := os.MkdirAll(i.paths.Dir, 0o755); err != nil {
			return fmt.Errorf("instance %s: %w", i.name, err)
		}
		if err := linkRocks(dir, i.paths.Dir); err != nil {
			return err
		}
	}

	return nil
}

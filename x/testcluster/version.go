package testcluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	// envBinary is the variable with a path to Tarantool. It is shared with
	// test_helpers.
	envBinary = "TARANTOOL_BIN"
	// versionTimeout limits a run of Tarantool that prints its version.
	versionTimeout = 30 * time.Second
)

// ErrRequirement is matched by the errors of New about an unmet requirement.
// Run skips the test in this case.
var ErrRequirement = errors.New("a requirement is not met")

var versionRe = regexp.MustCompile(`(?m)^Tarantool (Enterprise )?(\d+)\.(\d+)\S*`)

// version is a version of Tarantool.
type version struct {
	major, minor int
	enterprise   bool
	// text is the version as Tarantool prints it.
	text string
}

// isAtLeast tells whether the version is not older than the given one.
func (v version) isAtLeast(major, minor int) bool {
	return v.major > major || v.major == major && v.minor >= minor
}

// Requirement is a condition on the version of Tarantool. All the instances
// must meet it.
type Requirement struct {
	check func(v version) error
}

// MinVersion requires the version major.minor or a newer one.
func MinVersion(major, minor int) Requirement {
	return Requirement{check: func(v version) error {
		if !v.isAtLeast(major, minor) {
			return fmt.Errorf("%w: Tarantool %d.%d or newer is needed, got %q",
				ErrRequirement, major, minor, v.text)
		}
		return nil
	}}
}

// Enterprise requires the Enterprise Edition.
func Enterprise() Requirement {
	return Requirement{check: func(v version) error {
		if !v.enterprise {
			return fmt.Errorf("%w: Tarantool Enterprise is needed, got %q",
				ErrRequirement, v.text)
		}
		return nil
	}}
}

// checkRequirements checks the version against the requirements of the package
// and of the user.
func checkRequirements(v version, requirements []Requirement) error {
	if err := MinVersion(2, 11).check(v); err != nil {
		return err
	}

	for idx, requirement := range requirements {
		if requirement.check == nil {
			return fmt.Errorf("Require[%d] is empty", idx)
		}
		if err := requirement.check(v); err != nil {
			return err
		}
	}

	return nil
}

// findBinary returns an absolute path to Tarantool.
func findBinary(name string) (string, error) {
	if name == "" {
		name = os.Getenv(envBinary)
	}
	if name == "" {
		name = "tarantool"
	}

	path, err := exec.LookPath(name)
	if err != nil {
		return "", fmt.Errorf("Tarantool is not found, set %s or add it to PATH: %w",
			envBinary, err)
	}

	path, err = filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("Tarantool is not found: %w", err)
	}

	return path, nil
}

// detectVersion runs Tarantool to get its version.
func detectVersion(binary string, env []string) (version, error) {
	ctx, cancel := context.WithTimeout(context.Background(), versionTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, binary, "--version")
	cmd.Env = env

	out, err := cmd.CombinedOutput()
	if err != nil {
		return version{}, fmt.Errorf("failed to get the version of %s: %w\n%s", binary, err, out)
	}

	v, err := parseVersion(string(out))
	if err != nil {
		return version{}, fmt.Errorf("failed to get the version of %s: %w", binary, err)
	}

	return v, nil
}

func parseVersion(out string) (version, error) {
	match := versionRe.FindStringSubmatch(out)
	if match == nil {
		return version{}, fmt.Errorf("unexpected output %q", out)
	}

	major, err := strconv.Atoi(match[2])
	if err != nil {
		return version{}, fmt.Errorf("unexpected output %q: %w", out, err)
	}

	minor, err := strconv.Atoi(match[3])
	if err != nil {
		return version{}, fmt.Errorf("unexpected output %q: %w", out, err)
	}

	return version{
		major:      major,
		minor:      minor,
		enterprise: match[1] != "",
		text:       match[0],
	}, nil
}

// chooseBackend returns the backend for the versions.
func chooseBackend(backend Backend, versions []version) (Backend, error) {
	oldest := versions[0]
	for _, v := range versions {
		if !v.isAtLeast(oldest.major, oldest.minor) {
			oldest = v
		}
	}

	hasConfig := oldest.isAtLeast(3, 0)

	switch backend {
	case BackendAuto:
		if hasConfig {
			return BackendConfig, nil
		}
		return BackendScript, nil
	case BackendConfig:
		if !hasConfig {
			return 0, fmt.Errorf("BackendConfig needs Tarantool 3.0 or newer, got %q: "+
				"use BackendAuto or require MinVersion(3, 0)", oldest.text)
		}
		return backend, nil
	case BackendScript:
		return backend, nil
	default:
		return 0, fmt.Errorf("unknown backend %s", backend)
	}
}

// instanceEnv returns the environment for instances. Tarantool takes options
// from the TT_* variables, and they take precedence over the configuration.
func instanceEnv(environ []string) []string {
	res := make([]string, 0, len(environ))

	for _, env := range environ {
		if !strings.HasPrefix(env, "TT_") {
			res = append(res, env)
		}
	}

	return res
}

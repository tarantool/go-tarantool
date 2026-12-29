//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package rocks

import (
	"os"
	"os/exec"
)

// setGroup does nothing: only the command itself is killed. There is no tt for
// such platforms.
func setGroup(*exec.Cmd) {}

// tryLock does nothing, so parallel builds are not excluded.
func tryLock(*os.File) (bool, error) {
	return true, nil
}

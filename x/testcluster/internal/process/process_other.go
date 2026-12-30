//go:build !linux

package process

import (
	"os/exec"
)

// setKillOnExit does nothing: the platform has no equivalent of Pdeathsig, so
// the process may outlive a crashed parent.
func setKillOnExit(_ *exec.Cmd) {}

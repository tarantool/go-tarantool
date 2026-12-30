//go:build linux

package process

import (
	"os/exec"
	"syscall"
)

// setKillOnExit makes the kernel kill the process when the thread that started
// it exits. SIGKILL is used because a paused process does not handle SIGTERM
// and any other process may ignore it.
func setKillOnExit(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Pdeathsig: syscall.SIGKILL,
	}
}

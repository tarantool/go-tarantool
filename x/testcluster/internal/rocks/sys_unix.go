//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package rocks

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

// setGroup starts the command in its own process group and makes a done
// context kill the whole group: tt runs compilers and other tools.
func setGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
}

// tryLock takes a lock that belongs to the open file, not to the process, so it
// works between goroutines as well.
func tryLock(file *os.File) (bool, error) {
	for {
		err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		switch {
		case err == nil:
			return true, nil
		case errors.Is(err, syscall.EINTR):
			continue
		case errors.Is(err, syscall.EWOULDBLOCK):
			return false, nil
		default:
			return false, err
		}
	}
}

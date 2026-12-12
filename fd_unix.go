//go:build unix

package tarantool

import (
	"os"
	"syscall"
)

func socketFile(fd uintptr) (*os.File, error) {
	// Do not let a concurrent fork inherit the temporary descriptor.
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	dup, err := syscall.Dup(int(fd))
	if err != nil {
		return nil, err
	}
	syscall.CloseOnExec(dup)
	return os.NewFile(uintptr(dup), ""), nil
}

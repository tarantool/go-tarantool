//go:build unix

package tarantool

import "syscall"

func dupSocketFD(fd uintptr) (uintptr, error) {
	// Do not let a concurrent fork inherit the temporary descriptor.
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	dup, err := syscall.Dup(int(fd))
	if err != nil {
		return 0, err
	}
	syscall.CloseOnExec(dup)
	return uintptr(dup), nil
}

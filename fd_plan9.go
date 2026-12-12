package tarantool

import "syscall"

func dupSocketFD(fd uintptr) (uintptr, error) {
	dup, err := syscall.Dup(int(fd), -1)
	return uintptr(dup), err
}

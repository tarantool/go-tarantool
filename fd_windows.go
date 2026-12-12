package tarantool

import "syscall"

func dupSocketFD(fd uintptr) (uintptr, error) {
	proc, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0, err
	}
	var dup syscall.Handle
	err = syscall.DuplicateHandle(proc, syscall.Handle(fd), proc, &dup, 0, false,
		syscall.DUPLICATE_SAME_ACCESS)
	return uintptr(dup), err
}

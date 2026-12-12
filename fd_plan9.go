package tarantool

import (
	"os"
	"syscall"
)

func socketFile(fd uintptr) (*os.File, error) {
	dup, err := syscall.Dup(int(fd), -1)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(dup), ""), nil
}

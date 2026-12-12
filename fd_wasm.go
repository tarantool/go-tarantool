package tarantool

import (
	"errors"
	"os"
	"runtime"
)

func socketFile(fd uintptr) (*os.File, error) {
	if runtime.GOOS != "wasip1" {
		return nil, errors.ErrUnsupported
	}
	// WASI Preview 1 has no dup. net.FileConn shares the descriptor with
	// this file by reference counting, so the last close releases it.
	file := os.NewFile(fd, "")
	if file == nil {
		return nil, os.ErrInvalid
	}
	return file, nil
}

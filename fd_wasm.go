package tarantool

import "errors"

func dupSocketFD(fd uintptr) (uintptr, error) {
	return 0, errors.ErrUnsupported
}

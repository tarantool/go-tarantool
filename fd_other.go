//go:build !unix && !wasip1

package tarantool

import (
	"errors"
	"fmt"
	"os"
	"runtime"
)

func socketFile(_ uintptr) (*os.File, error) {
	if runtime.GOOS == "windows" {
		return nil, fmt.Errorf("raw socket descriptors on Windows: %w; use FileDialer with Go 1.25+",
			errors.ErrUnsupported)
	}
	return nil, errors.ErrUnsupported
}

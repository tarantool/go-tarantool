package tarantool

import (
	"errors"
	"fmt"
	"os"
)

func socketFile(_ uintptr) (*os.File, error) {
	return nil, fmt.Errorf("raw socket descriptors on Windows: %w; use FileDialer with Go 1.25+",
		errors.ErrUnsupported)
}

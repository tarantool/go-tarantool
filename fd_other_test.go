//go:build !unix && !wasip1

package tarantool_test

import (
	"errors"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
)

func TestFdDialer_Unsupported(t *testing.T) {
	_, err := (tarantool.FdDialer{}).Dial(t.Context(), tarantool.DialOpts{})
	require.ErrorIs(t, err, errors.ErrUnsupported)
	if runtime.GOOS == "windows" {
		require.ErrorContains(t, err, "FileDialer")
	}
}

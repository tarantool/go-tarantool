//go:build unix

package tarantool_test

import (
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/test_helpers"
)

func TestFdDialer_Dial(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	addr := l.Addr().String()

	cases := []testDialOpts{
		{
			name:                 "all is ok",
			expectedProtocolInfo: idResponseTyped.Clone(),
			isEmptyAuth:          true,
		},
		{
			name:                 "id request unsupported",
			expectedProtocolInfo: tarantool.ProtocolInfo{},
			isIdUnsupported:      true,
			isEmptyAuth:          true,
		},
		{
			name:          "greeting response error",
			wantErr:       true,
			expectedErr:   "failed to read greeting",
			isErrGreeting: true,
		},
		{
			name:        "id response error",
			wantErr:     true,
			expectedErr: "failed to identify",
			isErrId:     true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sock, err := net.Dial("tcp", addr)
			require.NoError(t, err)
			defer func() { _ = sock.Close() }()

			f, err := sock.(*net.TCPConn).File()
			require.NoError(t, err)
			defer func() { _ = f.Close() }()

			dialer := tarantool.FdDialer{
				Fd: f.Fd(),
			}
			testDialer(t, l, dialer, tc)
		})
	}
}

// Each dial must borrow the socket without taking ownership of the caller's
// descriptor, even when the previous dial's temporary file is collected.
func TestFdDialer_Redial(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	sock, err := net.Dial("tcp", l.Addr().String())
	require.NoError(t, err)
	defer func() { _ = sock.Close() }()
	peer, err := l.Accept()
	require.NoError(t, err)
	defer func() { _ = peer.Close() }()
	f, err := sock.(*net.TCPConn).File()
	require.NoError(t, err)
	defer func() { _ = f.Close() }()

	dialer := tarantool.FdDialer{Fd: f.Fd()}
	for range 2 {
		runtime.GC()
		runtime.GC()
		_, err = peer.Write(testDialVersion[:])
		require.NoError(t, err)
		_, err = peer.Write(testDialSalt[:])
		require.NoError(t, err)
		_, err = peer.Write(idResponse)
		require.NoError(t, err)
		conn, err := dialer.Dial(t.Context(), tarantool.DialOpts{IoTimeout: time.Second})
		require.NoError(t, err)
		require.NoError(t, conn.Close())
	}
}

func TestFdDialer_Dial_requirements(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	addr := l.Addr().String()

	sock, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	defer func() { _ = sock.Close() }()

	f, err := sock.(*net.TCPConn).File()
	require.NoError(t, err)
	defer func() { _ = f.Close() }()

	dialer := tarantool.FdDialer{
		Fd: f.Fd(),
		RequiredProtocolInfo: tarantool.ProtocolInfo{
			Features: []iproto.Feature{42},
		},
	}

	testDialAccept(testDialOpts{}, l)
	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()

	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})
	if err == nil {
		_ = conn.Close()
	}
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid server protocol")
}

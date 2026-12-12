//go:build unix || (windows && go1.25)

package tarantool_test

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
)

func TestFileDialer(t *testing.T) {
	for _, tc := range []struct {
		name     string
		required tarantool.ProtocolInfo
		wantErr  bool
	}{
		{name: "success"},
		{name: "unsupported feature", required: tarantool.ProtocolInfo{
			Features: []iproto.Feature{42},
		}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer func() { _ = l.Close() }()
			sock, err := net.Dial("tcp", l.Addr().String())
			require.NoError(t, err)
			defer func() { _ = sock.Close() }()
			file, err := sock.(*net.TCPConn).File()
			require.NoError(t, err)
			defer func() { _ = file.Close() }()

			testDialAccept(testDialOpts{isEmptyAuth: true}, l)
			d := tarantool.FileDialer{File: file, RequiredProtocolInfo: tc.required}
			conn, err := d.Dial(t.Context(), tarantool.DialOpts{IoTimeout: time.Second})
			if tc.wantErr {
				require.ErrorContains(t, err, "invalid server protocol")
			} else {
				require.NoError(t, err)
				assert.Equal(t, l.Addr().String(), conn.Addr().String())
				assert.Equal(t, idResponseTyped, conn.ProtocolInfo())
				require.NoError(t, conn.Close())
			}
			runtime.GC()
			dup, err := net.FileConn(file)
			require.NoError(t, err, "the caller still owns the file")
			require.NoError(t, dup.Close())
		})
	}
}

// FileDialer borrows a connected socket file. The caller closes the file.
func ExampleFileDialer() {
	addr := dialer.Address
	c, err := net.Dial("tcp", addr)
	if err != nil {
		fmt.Printf("can't establish connection: %v\n", err)
		return
	}
	defer func() { _ = c.Close() }()
	f, err := c.(*net.TCPConn).File()
	if err != nil {
		fmt.Printf("unexpected error: %v\n", err)
		return
	}
	defer func() { _ = f.Close() }()
	dialer := tarantool.FileDialer{File: f}
	conn, err := tarantool.Connect(context.Background(), dialer, opts)
	if err != nil {
		fmt.Printf("connect error: %v\n", err)
		return
	}
	defer func() { _ = conn.Close() }()
	_, err = conn.Do(tarantool.NewPingRequest()).Get()
	fmt.Println(err)
	// Output:
	// <nil>
}

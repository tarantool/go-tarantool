//go:build unix || plan9

package tarantool_test

import (
	"context"
	"fmt"
	"net"

	"github.com/tarantool/go-tarantool/v3"
)

// This example demonstrates how to use an existing socket file descriptor
// to establish a connection with Tarantool. This can be useful if the socket fd
// was inherited from the Tarantool process itself.
// For details, please see TestFdDialer in tarantool_test.go.
func ExampleFdDialer() {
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
	dialer := tarantool.FdDialer{
		Fd: f.Fd(),
	}
	// Use an existing socket fd to create connection with Tarantool.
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

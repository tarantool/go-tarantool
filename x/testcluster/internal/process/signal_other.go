//go:build !unix

package process

import (
	"syscall"
)

// The platform has no such signals. The numbers are the Linux ones, an attempt
// to send them returns an error.
const (
	sigStop = syscall.Signal(19)
	sigCont = syscall.Signal(18)
)

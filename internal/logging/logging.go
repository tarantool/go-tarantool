// Package logging holds the log attribute keys shared by packages of the
// module, so an attribute has the same key in logs of every package.
//
// The packages export these keys under their own names, for example
// tarantool.LogKeyError and pool.LogKeyError, which stay for backward
// compatibility.
package logging

const (
	// KeyError is the key of an error.
	KeyError = "error"
	// KeyAddress is the key of a connection address.
	KeyAddress = "address"
	// KeyInstance is the key of a pool instance name.
	KeyInstance = "instance"
)

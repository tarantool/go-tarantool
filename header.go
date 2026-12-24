package tarantool

import "github.com/tarantool/go-iproto"

// Header is a response header.
type Header struct {
	// RequestId is an id of a corresponding request.
	RequestId uint32
	// Error is the server error code or ErrorNo on success. To distinguish
	// ER_UNKNOWN from success, use HasError() on standard responses or
	// decode the response body.
	Error iproto.Error
}

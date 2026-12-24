package tarantool

import (
	"github.com/tarantool/go-iproto"
)

const (
	packetLengthBytes = 5
)

const (
	// ErrorNo is the error code of a successful response. ER_UNKNOWN has
	// the same code; standard responses distinguish it with HasError().
	ErrorNo = iproto.ER_UNKNOWN
)

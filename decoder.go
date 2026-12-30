package tarantool

import (
	"io"

	"github.com/vmihailenco/msgpack/v5"
)

func untypedMapDecoder(dec *msgpack.Decoder) (_ any, err error) {
	defer recoverDecode(&err)

	return dec.DecodeUntypedMap()
}

func getDecoder(r io.Reader) *msgpack.Decoder {
	d := msgpack.GetDecoder()

	d.Reset(r)
	d.SetMapDecoder(untypedMapDecoder)

	return d
}

// decodeInterface is like Decoder.DecodeInterface, but returns an error if the
// decoder panics because of unexpected data.
func decodeInterface(dec *msgpack.Decoder) (_ any, err error) {
	defer recoverDecode(&err)

	return dec.DecodeInterface()
}

// putDecoder returns the decoder to the pool. It must not be called if the decoder
// has returned an error: it may keep recording the input after that, and Reset does
// not stop it.
func putDecoder(dec *msgpack.Decoder) {
	msgpack.PutDecoder(dec)
}

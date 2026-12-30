package tarantool

import (
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"runtime"
	"strconv"
	"strings"

	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

// Extension types with decoders in the msgpack package and in subpackages.
const (
	msgpackInternedExtID = -128
	msgpackTimeExtID     = -1
	decimalExtID         = 1
	uuidExtID            = 2
	datetimeExtID        = 4
	arrowExtID           = 8
)

const (
	// maxMsgpackNesting is the maximum nesting of arrays, maps and extension
	// values. The decoder is recursive, so a deeper value could overflow the
	// stack. The value is the same as in encoding/json.
	maxMsgpackNesting = 10000
	// maxBoxErrorNesting is the maximum nesting of errors in fields of other
	// errors, the same as in Tarantool. The decoder copies the payload at
	// each level.
	maxBoxErrorNesting = 15
)

var (
	errMsgpackTruncated = fmt.Errorf("malformed MessagePack: %w", io.ErrUnexpectedEOF)
	errMsgpackCode      = errors.New("malformed MessagePack: unknown code")
	errMsgpackInterned  = errors.New("malformed MessagePack: too big index of a string")
	errMsgpackNesting   = errors.New("malformed MessagePack: too many nested values")
	errMsgpackExtAsMap  = errors.New("unexpected extension value instead of a map")
)

// msgpackChecker checks a structure of MessagePack data before decoding.
//
// The decoder trusts the data: it allocates memory by a length from a header of
// an array or a map and calls itself for nested values. So several bytes are
// enough to exhaust the memory, and it is not possible to recover from that. The
// checker guarantees that all announced elements exist and that the nesting is
// limited.
type msgpackChecker struct {
	data []byte
	// denied are sorted positions that must not be read by ReadByte because it
	// is an attempt to read an extension value as a map, see checkExt.
	denied []int
	// ambiguous are sorted positions of extension values that have to be
	// rewritten, see rewriteExts.
	ambiguous []int
}

// checkMsgpack checks that a value at pos is safe to decode if positions from the
// denied list are not available for ReadByte. The list reuses the memory of the
// denied argument. The returned data should be used instead of the original one:
// it has the same value at the same position. The last result is a position after the
// value.
func checkMsgpack(data []byte, pos int, denied []int) ([]byte, []int, int, error) {
	checker := msgpackChecker{data: data, denied: denied[:0]}
	end, err := checker.check(pos, len(data), 0, 0)
	if err != nil {
		return nil, nil, 0, err
	}

	if len(checker.ambiguous) > 0 {
		checker.data = rewriteExts(data, checker.ambiguous)
		checker.denied = checker.denied[:0]
		checker.ambiguous = nil
		if end, err = checker.check(pos, len(checker.data), 0, 0); err != nil {
			return nil, nil, 0, err
		}
	}

	return checker.data, checker.denied, end, nil
}

// rewriteExts returns a copy of the data where extension values at the positions
// have another form, so it is possible to distinguish DecodeMapLen, which reads a map
// from an extension value, from all other code:
//   - A value with an empty payload gets a two byte size instead of a one byte one.
//     Only DecodeMapLen reads it byte by byte. Otherwise, there is nothing to deny,
//     and DecodeMapLen would read the next value.
//   - A one byte index of an interned string becomes a two byte one. The first byte
//     is zero, so it does not look like a map.
//
// Tarantool does not use such values, so there is no need to avoid the copy.
func rewriteExts(data []byte, positions []int) []byte {
	rewritten := make([]byte, 0, len(data)+len(positions))
	copied := 0
	for _, pos := range positions {
		rewritten = append(rewritten, data[copied:pos]...)
		// The token has been already checked.
		token, _ := readMsgpackToken(data[pos:])
		copied = pos + token.size

		extID := data[pos+token.header-1]
		if token.size == token.header {
			rewritten = append(rewritten, msgpcode.Ext16, 0, 0, extID)
		} else {
			rewritten = append(rewritten, msgpcode.FixExt2, extID, 0, data[copied-1])
		}
	}
	return append(rewritten, data[copied:]...)
}

// check checks a single value at pos and returns a position after it. The value
// must end before the end position.
func (c *msgpackChecker) check(pos, end, nesting, errNesting int) (int, error) {
	// Numbers of values left in outer containers. The buffer is enough for
	// usual responses, so they are checked without allocations.
	var buf [16]int
	outer := buf[:0]
	left := 1 // Number of values left in the current container.

	for {
		if pos >= end {
			return 0, errMsgpackTruncated
		}

		if size := int(msgpackSizes[c.data[pos]]); size > 0 {
			if size > end-pos {
				return 0, errMsgpackTruncated
			}
			pos += size
		} else {
			token, err := readMsgpackToken(c.data[pos:end])
			if err != nil {
				return 0, err
			}

			if token.items > 0 || token.ext {
				if nesting+len(outer) >= maxMsgpackNesting {
					return 0, errMsgpackNesting
				}
			}

			if token.ext {
				err := c.checkExt(pos, token, nesting+len(outer)+1, errNesting)
				if err != nil {
					return 0, err
				}
			}

			pos += token.size

			if token.items > 0 {
				outer = append(outer, left)
				left = token.items
				continue
			}
		}

		left--
		for left == 0 {
			if len(outer) == 0 {
				return pos, nil
			}
			left = outer[len(outer)-1] - 1
			outer = outer[:len(outer)-1]
		}
	}
}

// checkExt checks a payload of an extension value at pos.
//
// A payload could be decoded as MessagePack in two cases. A decoder of the type may
// do it, and msgpack.Decoder.DecodeMapLen skips a header of an extension value and
// reads a map from the payload of any type, so it happens where a map is expected.
// It is safe only for valid values. The first malformed one is denied: the payload
// could be a valid one of another format, a UUID for example, so it is not an error
// by itself.
func (c *msgpackChecker) checkExt(pos int, token msgpackToken, nesting, errNesting int) error {
	extID := int8(c.data[pos+token.header-1])
	payload := pos + token.header
	end := pos + token.size

	if payload == end {
		if c.data[pos] == msgpcode.Ext8 {
			c.ambiguous = append(c.ambiguous, pos)
		} else {
			// The first byte of the size.
			c.denied = append(c.denied, pos+1)
		}
		return nil
	}

	switch extID {
	case errorExtID:
		if errNesting == maxBoxErrorNesting {
			return errMsgpackNesting
		}
		errNesting++
	case msgpackInternedExtID:
		// The decoder converts an index to int and does not expect a negative
		// result.
		if strconv.IntSize == 32 && end-payload == 4 && c.data[payload] > math.MaxInt8 {
			return errMsgpackInterned
		}
		if !isMsgpackMapStart(c.data[payload]) {
			return nil
		}
		if end-payload == 1 {
			c.ambiguous = append(c.ambiguous, pos)
			return nil
		}
	case msgpackTimeExtID, decimalExtID, uuidExtID, datetimeExtID, arrowExtID:
		// The decoders of the types read the whole payload at once, so only
		// DecodeMapLen matters. It returns an error itself for other codes.
		if !isMsgpackMapStart(c.data[payload]) {
			return nil
		}
	}

	for next := payload; next < end; {
		denied, ambiguous := len(c.denied), len(c.ambiguous)

		valueEnd, err := c.check(next, end, nesting, errNesting)
		if err == nil && len(c.ambiguous) == ambiguous {
			next = valueEnd
			continue
		}
		if err != nil && extID == errorExtID && next == payload {
			return err
		}

		c.denied = append(c.denied[:denied], next)
		c.ambiguous = c.ambiguous[:ambiguous]

		break
	}

	return nil
}

// isMsgpackMapStart returns true if DecodeMapLen accepts the code.
func isMsgpackMapStart(code byte) bool {
	return code == msgpcode.Nil || code == msgpcode.Map16 || code == msgpcode.Map32 ||
		msgpcode.IsFixedMap(code)
}

// msgpackSizes contains sizes of values that are defined by the code only. It is
// zero for other codes.
var msgpackSizes = func() (sizes [256]uint8) {
	for i := range sizes {
		code := byte(i)
		switch {
		case msgpcode.IsFixedNum(code):
			sizes[i] = 1
		case msgpcode.IsFixedString(code):
			sizes[i] = 1 + code&msgpcode.FixedStrMask
		}
	}

	for _, code := range []byte{msgpcode.Nil, msgpcode.False, msgpcode.True} {
		sizes[code] = 1
	}
	for _, code := range []byte{msgpcode.Uint8, msgpcode.Int8} {
		sizes[code] = 2
	}
	for _, code := range []byte{msgpcode.Uint16, msgpcode.Int16} {
		sizes[code] = 3
	}
	for _, code := range []byte{msgpcode.Uint32, msgpcode.Int32, msgpcode.Float} {
		sizes[code] = 5
	}
	for _, code := range []byte{msgpcode.Uint64, msgpcode.Int64, msgpcode.Double} {
		sizes[code] = 9
	}

	return sizes
}()

// msgpackToken is a header of an array or a map or a whole value of another type.
type msgpackToken struct {
	// size is a size of the token.
	size int
	// header is a size of a header of an extension value.
	header int
	// items is a number of values in an array or a map.
	items int
	// ext is true for an extension value.
	ext bool
}

// readMsgpackToken reads the first token of not empty data. The code of the token
// must not be in msgpackSizes.
func readMsgpackToken(data []byte) (msgpackToken, error) {
	var (
		code   = data[0]
		length int // Size of a length after the code.
		size   uint64
		items  uint64
		ext    = msgpcode.IsExt(code)
	)

	switch code {
	case msgpcode.Str8, msgpcode.Bin8, msgpcode.Ext8:
		length = 1
	case msgpcode.Str16, msgpcode.Bin16, msgpcode.Ext16, msgpcode.Array16, msgpcode.Map16:
		length = 2
	case msgpcode.Str32, msgpcode.Bin32, msgpcode.Ext32, msgpcode.Array32, msgpcode.Map32:
		length = 4
	case msgpcode.FixExt1, msgpcode.FixExt2, msgpcode.FixExt4, msgpcode.FixExt8,
		msgpcode.FixExt16:
		size = 1 << (code - msgpcode.FixExt1)
	default:
		switch {
		case msgpcode.IsFixedArray(code):
			items = uint64(code & msgpcode.FixedArrayMask)
		case msgpcode.IsFixedMap(code):
			items = 2 * uint64(code&msgpcode.FixedMapMask)
		default:
			return msgpackToken{}, fmt.Errorf("%w %#x", errMsgpackCode, code)
		}
	}

	header := 1 + length
	if len(data) < header {
		return msgpackToken{}, errMsgpackTruncated
	}
	for _, b := range data[1:header] {
		size = size<<8 | uint64(b)
	}

	switch code {
	case msgpcode.Array16, msgpcode.Array32:
		items, size = size, 0
	case msgpcode.Map16, msgpcode.Map32:
		items, size = 2*size, 0
	}

	if ext {
		header++ // The extension type.
	}

	// Any value takes at least one byte.
	if uint64(header)+size+items > uint64(len(data)) {
		return msgpackToken{}, errMsgpackTruncated
	}

	return msgpackToken{
		size:   header + int(size),
		header: header,
		items:  int(items),
		ext:    ext,
	}, nil
}

// recoverDecode converts a panic of the decoder caused by unexpected data to an
// error. The decoder panics on:
//   - insertion of a key of an unhashable type, an array for example, into a map;
//   - nil instead of an extension value which is not decoded into a pointer;
//   - decoding into an interface which already has a value, because of a duplicate
//     key for example;
//   - a value of a type that does not implement a destination interface.
//
// Other panics are not affected. It must be called directly by a defer statement.
func recoverDecode(err *error) {
	r := recover()
	if r == nil {
		return
	}

	switch p := r.(type) {
	case *reflect.ValueError:
		*err = fmt.Errorf("unexpected MessagePack value: %w", p)
	case runtime.Error:
		if !strings.Contains(p.Error(), "hash of unhashable type") {
			panic(r)
		}
		*err = fmt.Errorf("unsupported type of a map key: %w", p)
	case string:
		if !strings.HasPrefix(p, "reflect") {
			panic(r)
		}
		*err = fmt.Errorf("unexpected MessagePack value: %s", p)
	default:
		panic(r)
	}
}

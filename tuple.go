package tarantool

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/tarantool/go-iproto"
	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

// tupleExtID is a MessagePack extension type of a tuple with a format.
const tupleExtID = 7

// TupleFormat describes fields of a tuple, in the order of the fields. It may
// be shorter than the tuple or empty: a format does not have to describe all
// fields.
type TupleFormat []Field

// FormattedTuple is a tuple with a format.
//
// Use it as a target type to get a format along with data, for example,
// decode a response of a select request into []FormattedTuple or a response
// of a call request into a structure with a FormattedTuple field. It could
// be used at any level of nesting. The Format is nil if a server did not
// send it.
//
// A server sends formats only if a corresponding protocol feature is listed in
// the RequiredProtocolInfo field of a dialer. It requires Tarantool 3.0 or
// newer. The features are:
//   - iproto.IPROTO_FEATURE_DML_TUPLE_EXTENSION for select, insert, replace,
//     update and delete requests.
//   - iproto.IPROTO_FEATURE_CALL_RET_TUPLE_EXTENSION for call and eval
//     requests.
//
// A custom Response that parses a body on its own, without DecodeBaseResponse,
// must be ready for tuple extension values if such a feature is required.
//
// All tuples of a response with the same format share the Format value, so it
// must not be modified.
//
// In arguments of call and eval requests, at any level of nesting, a tuple with
// a non-nil Format is sent along with the format, so a function receives
// a box.tuple object with access to fields by names. A function receives an
// ordinary table if the Format is nil or if a server does not support
// iproto.IPROTO_FEATURE_CALL_ARG_TUPLE_EXTENSION. The feature does not have
// to be required in a dialer.
//
// A box.tuple object is not a table, so functions that check for a table reject
// it, functions of the crud module among them. Set the Format to nil to pass
// a tuple to such a function.
type FormattedTuple struct {
	// Fields contains values of the tuple fields.
	Fields []any
	// Format describes the tuple fields.
	Format TupleFormat
}

var (
	_ msgpack.CustomDecoder = (*FormattedTuple)(nil)
	_ msgpack.CustomEncoder = FormattedTuple{}
)

// Get returns a value of the field by its name. It returns false if the
// format has no such field or the tuple is too short to contain it.
func (t FormattedTuple) Get(name string) (any, bool) {
	for i, field := range t.Format {
		if i >= len(t.Fields) {
			break
		}
		if field.Name == name {
			return t.Fields[i], true
		}
	}
	return nil, false
}

// Map returns values of the tuple fields by their names. Fields that are not
// described by the format are omitted.
func (t FormattedTuple) Map() map[string]any {
	size := min(len(t.Format), len(t.Fields))
	fields := make(map[string]any, size)
	for i, field := range t.Format[:size] {
		if field.Name != "" {
			fields[field.Name] = t.Fields[i]
		}
	}
	return fields
}

// DecodeMsgpack decodes a tuple from a MessagePack array. The format is set
// only if the tuple is decoded directly from a response.
func (t *FormattedTuple) DecodeMsgpack(d *msgpack.Decoder) error {
	var format TupleFormat
	if buf, ok := d.Buffered().(*smallBuf); ok {
		format = buf.tupleFormat()
	}

	fields, err := d.DecodeSlice()
	if err != nil {
		return fmt.Errorf("failed to decode a tuple: %w", err)
	}

	*t = FormattedTuple{Fields: fields, Format: format}
	return nil
}

// EncodeMsgpack encodes the tuple as a MessagePack array without the format,
// except for arguments of call and eval requests: there the tuple is encoded
// with the format if the format is not nil and a server supports it.
// Values of fixed-size signed integer types are encoded in the same way as int
// values, so a decoded tuple with unsigned fields could be sent back.
func (t FormattedTuple) EncodeMsgpack(enc *msgpack.Encoder) error {
	if t.Format != nil {
		if buf, ok := enc.Writer().(*smallWBuf); ok && buf.tupleArgs.enabled {
			return t.encodeWithFormat(enc, buf)
		}
	}
	return t.encodeFields(enc)
}

// encodeWithFormat encodes the tuple as a tuple extension value.
func (t FormattedTuple) encodeWithFormat(enc *msgpack.Encoder, buf *smallWBuf) error {
	const headerSize = 6

	start := buf.Len()
	// The length is unknown until the tuple is encoded.
	buf.b = append(buf.b, msgpcode.Ext32, 0, 0, 0, 0, tupleExtID)
	if err := enc.EncodeUint(buf.tupleArgs.formatID(t.Format)); err != nil {
		return err
	}

	// A field of a tuple can not be a tuple with a format.
	buf.tupleArgs.enabled = false
	err := t.encodeFields(enc)
	buf.tupleArgs.enabled = true
	if err != nil {
		return err
	}

	size := buf.Len() - start - headerSize
	binary.BigEndian.PutUint32(buf.b[start+1:], uint32(size))
	return nil
}

func (t FormattedTuple) encodeFields(enc *msgpack.Encoder) error {
	if err := enc.EncodeArrayLen(len(t.Fields)); err != nil {
		return err
	}
	for _, field := range t.Fields {
		if err := encodeTupleField(enc, field); err != nil {
			return err
		}
	}
	return nil
}

// encodeTupleField encodes a value of a tuple field. The encoder preserves
// a size of a signed integer, but a server does not accept such value as
// an unsigned one even if it is positive.
func encodeTupleField(enc *msgpack.Encoder, field any) error {
	switch value := field.(type) {
	case int8:
		return enc.EncodeInt(int64(value))
	case int16:
		return enc.EncodeInt(int64(value))
	case int32:
		return enc.EncodeInt(int64(value))
	case int64:
		return enc.EncodeInt(value)
	default:
		return enc.Encode(field)
	}
}

// tupleArgs is a state of encoding of request arguments that contain tuples
// with formats.
type tupleArgs struct {
	// supported is true if a server accepts tuples with formats in arguments.
	supported bool
	// enabled is true while arguments of a request are being encoded.
	enabled bool
	// formats are formats of already encoded tuples of the request, an index
	// of a format is its id.
	formats []TupleFormat
}

// formatID returns an id of the format for the current request.
func (a *tupleArgs) formatID(format TupleFormat) uint64 {
	for i := range a.formats {
		if slices.Equal(a.formats[i], format) {
			return uint64(i)
		}
	}
	a.formats = append(a.formats, format)
	return uint64(len(a.formats) - 1)
}

// tupleArgsBuf returns a buffer to encode the arguments with formats of tuples
// or nil if the arguments must be encoded without them.
func tupleArgsBuf(enc *msgpack.Encoder, args any) *smallWBuf {
	switch args.(type) {
	case nil, FormattedTuple, *FormattedTuple:
		// The tuple is a list of the arguments here, not an argument.
		return nil
	}
	if buf, ok := enc.Writer().(*smallWBuf); ok && buf.tupleArgs.supported {
		return buf
	}
	return nil
}

// encodeTupleFormats encodes a dictionary of tuple formats.
func encodeTupleFormats(enc *msgpack.Encoder, formats []TupleFormat) error {
	if err := enc.EncodeMapLen(len(formats)); err != nil {
		return err
	}
	for id, format := range formats {
		if err := enc.EncodeUint(uint64(id)); err != nil {
			return err
		}
		if err := enc.EncodeArrayLen(len(format)); err != nil {
			return err
		}
		for _, field := range format {
			if err := encodeFormatField(enc, field); err != nil {
				return err
			}
		}
	}
	return nil
}

// encodeFormatField encodes a field of a tuple format. The id is not a part
// of a format.
func encodeFormatField(enc *msgpack.Encoder, field Field) error {
	size := 1
	if field.Type != "" {
		size++
	}
	if field.IsNullable {
		size++
	}
	if err := enc.EncodeMapLen(size); err != nil {
		return err
	}

	if err := encodeStrings(enc, "name", field.Name); err != nil {
		return err
	}
	if field.Type != "" {
		if err := encodeStrings(enc, "type", field.Type); err != nil {
			return err
		}
	}
	if field.IsNullable {
		if err := enc.EncodeString("is_nullable"); err != nil {
			return err
		}
		return enc.EncodeBool(true)
	}
	return nil
}

func encodeStrings(enc *msgpack.Encoder, values ...string) error {
	for _, value := range values {
		if err := enc.EncodeString(value); err != nil {
			return err
		}
	}
	return nil
}

// tupleRef links a tuple in a buffer with its format.
type tupleRef struct {
	// offset is a position of the tuple array in the buffer.
	offset int
	format TupleFormat
}

// tupleFormat returns a format of the tuple at the current position.
func (s *smallBuf) tupleFormat() TupleFormat {
	i := sort.Search(len(s.tuples), func(i int) bool {
		return s.tuples[i].offset >= s.p
	})
	if i < len(s.tuples) && s.tuples[i].offset == s.p {
		return s.tuples[i].format
	}
	return nil
}

// extTuple is a tuple extension value found in a response body.
type extTuple struct {
	// start is a position of the extension value.
	start int
	// data is a position of the tuple array inside the extension value.
	data int
	// formatID is a key in the dictionary of formats.
	formatID uint64
}

// unwrapTuples replaces tuple extension values in a response body with plain
// arrays, so the response could be decoded in the same way with and without
// formats. Formats are stored in the buffer for FormattedTuple.DecodeMsgpack().
//
// If nested is false, then the values are searched for only if the data starts
// with a tuple, it is enough for responses that contain nothing but tuples.
//
// The buffer is left as is if there is nothing to replace. A malformed body is
// left as is too: a decoder returns a more meaningful error for it.
func (s *smallBuf) unwrapTuples(nested bool) error {
	tuples, formatsPos := findTuples(s.b, s.p, nested)
	if len(tuples) == 0 || formatsPos < 0 {
		return nil
	}

	formats, err := decodeTupleFormats(s.b, formatsPos)
	if err != nil {
		return fmt.Errorf("failed to decode tuple formats: %w", err)
	}

	refs := make([]tupleRef, len(tuples))
	for i, tuple := range tuples {
		format, ok := formats[tuple.formatID]
		if !ok {
			return fmt.Errorf("unknown tuple format id %d", tuple.formatID)
		}
		refs[i].format = format
	}

	pos := tuples[0].start
	for i, tuple := range tuples {
		end := len(s.b)
		if i+1 < len(tuples) {
			end = tuples[i+1].start
		}
		refs[i].offset = pos
		pos += copy(s.b[pos:], s.b[tuple.data:end])
	}
	s.b = s.b[:pos]
	s.tuples = refs

	return nil
}

// decodeTupleFormats decodes a dictionary of tuple formats.
func decodeTupleFormats(b []byte, pos int) (map[uint64]TupleFormat, error) {
	d := getDecoder(&smallBuf{b: b, p: pos})
	defer putDecoder(d)

	count, err := d.DecodeMapLen()
	if err != nil {
		return nil, err
	}

	formats := make(map[uint64]TupleFormat)
	for range count {
		id, err := d.DecodeUint64()
		if err != nil {
			return nil, err
		}
		fieldCount, err := d.DecodeArrayLen()
		if err != nil {
			return nil, err
		}
		format := TupleFormat{}
		for i := range fieldCount {
			field := Field{}
			if err := field.DecodeMsgpack(d); err != nil {
				return nil, err
			}
			field.Id = uint32(i)
			format = append(format, field)
		}
		formats[id] = format
	}
	return formats, nil
}

// findTuples looks for tuple extension values in the data of a response body
// that starts at the position. It returns the values and a position of the
// dictionary of formats, or -1 if there is no dictionary.
func findTuples(b []byte, pos int, nested bool) ([]extTuple, int) {
	const notFound = -1

	body, ok := parseToken(b, pos)
	if !ok || !msgpackIsMap(b[pos]) {
		return nil, notFound
	}

	var tuples []extTuple
	formatsPos := notFound
	pos = body.next
	for range body.children / 2 {
		key, next, ok := parseUint(b, pos)
		if !ok {
			return nil, notFound
		}
		pos = next

		switch iproto.Key(key) {
		case iproto.IPROTO_DATA:
			if !nested && !startsWithTuple(b, pos) {
				return nil, notFound
			}
			pos, ok = skipValue(b, pos, &tuples)
		case iproto.IPROTO_TUPLE_FORMATS:
			formatsPos = pos
			pos, ok = skipValue(b, pos, nil)
		default:
			pos, ok = skipValue(b, pos, nil)
		}
		if !ok {
			return nil, notFound
		}
	}
	return tuples, formatsPos
}

// startsWithTuple returns true if the value at the position is an array and
// its first element is a tuple extension value.
func startsWithTuple(b []byte, pos int) bool {
	array, ok := parseToken(b, pos)
	if !ok || !msgpackIsArray(b[pos]) || array.children == 0 {
		return false
	}
	first, ok := parseToken(b, array.next)
	return ok && first.isTuple
}

// skipValue returns a position after the value at the position. It appends
// all found tuple extension values, including nested ones, to the tuples if
// it is not nil.
func skipValue(b []byte, pos int, tuples *[]extTuple) (int, bool) {
	for left := 1; left > 0; left-- {
		token, ok := parseToken(b, pos)
		if !ok {
			return 0, false
		}
		if token.isTuple && tuples != nil {
			id, data, ok := parseUint(b, token.payload)
			if !ok || !isArray(b[:token.next], data) {
				return 0, false
			}
			*tuples = append(*tuples, extTuple{start: pos, data: data, formatID: id})
		}
		pos = token.next
		left += token.children
	}
	return pos, true
}

// isArray returns true if the data from the position to the end is exactly one
// array.
func isArray(b []byte, pos int) bool {
	if pos >= len(b) || !msgpackIsArray(b[pos]) {
		return false
	}
	end, ok := skipValue(b, pos, nil)
	return ok && end == len(b)
}

// token is a MessagePack value without nested values.
type token struct {
	// payload is a position after the header of the value.
	payload int
	// next is a position after the value, it is a position of the first
	// nested value for arrays and maps.
	next int
	// children is a count of nested values.
	children int
	// isTuple is true for a tuple extension value.
	isTuple bool
}

// parseToken parses a token at the position. It returns false if the data is
// malformed.
func parseToken(b []byte, pos int) (token, bool) {
	if pos >= len(b) {
		return token{}, false
	}
	code := b[pos]
	pos++

	// Size of the length that follows the code, length of the payload and
	// count of nested values per a unit of the length.
	var lenSize, size, perUnit int
	var isExt bool

	switch {
	case msgpcode.IsFixedNum(code):
	case msgpcode.IsFixedMap(code):
		size, perUnit = int(code&msgpcode.FixedMapMask), 2
	case msgpcode.IsFixedArray(code):
		size, perUnit = int(code&msgpcode.FixedArrayMask), 1
	case msgpcode.IsFixedString(code):
		size = int(code & msgpcode.FixedStrMask)
	default:
		switch code {
		case msgpcode.Nil, msgpcode.False, msgpcode.True:
		case msgpcode.Uint8, msgpcode.Int8:
			size = 1
		case msgpcode.Uint16, msgpcode.Int16:
			size = 2
		case msgpcode.Uint32, msgpcode.Int32, msgpcode.Float:
			size = 4
		case msgpcode.Uint64, msgpcode.Int64, msgpcode.Double:
			size = 8
		case msgpcode.FixExt1, msgpcode.FixExt2, msgpcode.FixExt4,
			msgpcode.FixExt8, msgpcode.FixExt16:
			size, isExt = 1<<(code-msgpcode.FixExt1), true
		case msgpcode.Bin8, msgpcode.Str8:
			lenSize = 1
		case msgpcode.Bin16, msgpcode.Str16:
			lenSize = 2
		case msgpcode.Bin32, msgpcode.Str32:
			lenSize = 4
		case msgpcode.Ext8:
			lenSize, isExt = 1, true
		case msgpcode.Ext16:
			lenSize, isExt = 2, true
		case msgpcode.Ext32:
			lenSize, isExt = 4, true
		case msgpcode.Array16:
			lenSize, perUnit = 2, 1
		case msgpcode.Array32:
			lenSize, perUnit = 4, 1
		case msgpcode.Map16:
			lenSize, perUnit = 2, 2
		case msgpcode.Map32:
			lenSize, perUnit = 4, 2
		default:
			return token{}, false
		}
	}

	if lenSize > 0 {
		length, ok := bigEndianUint(b, pos, lenSize)
		// Any element takes at least one byte.
		if !ok || length > uint64(len(b)-pos) {
			return token{}, false
		}
		pos += lenSize
		size = int(length)
	}

	isTuple := false
	if isExt {
		if pos >= len(b) {
			return token{}, false
		}
		isTuple = b[pos] == tupleExtID
		pos++
	}

	if perUnit > 0 {
		return token{payload: pos, next: pos, children: size * perUnit}, true
	}
	if size > len(b)-pos {
		return token{}, false
	}
	return token{payload: pos, next: pos + size, isTuple: isTuple}, true
}

// parseUint parses an unsigned integer at the position and returns a position
// after it.
func parseUint(b []byte, pos int) (uint64, int, bool) {
	if pos >= len(b) {
		return 0, 0, false
	}

	var size int
	switch code := b[pos]; {
	case code <= math.MaxInt8:
		return uint64(code), pos + 1, true
	case code == msgpcode.Uint8:
		size = 1
	case code == msgpcode.Uint16:
		size = 2
	case code == msgpcode.Uint32:
		size = 4
	case code == msgpcode.Uint64:
		size = 8
	default:
		return 0, 0, false
	}

	value, ok := bigEndianUint(b, pos+1, size)
	return value, pos + 1 + size, ok
}

// bigEndianUint reads an unsigned integer of the size at the position.
func bigEndianUint(b []byte, pos int, size int) (uint64, bool) {
	if size > len(b)-pos {
		return 0, false
	}
	var value [8]byte
	copy(value[len(value)-size:], b[pos:pos+size])
	return binary.BigEndian.Uint64(value[:]), true
}

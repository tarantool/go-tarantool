package tarantool

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"
	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

var (
	// Headers of an array and a map with 4294967295 elements.
	hugeArray = []byte{0xdd, 0xff, 0xff, 0xff, 0xff}
	hugeMap   = []byte{0xdf, 0xff, 0xff, 0xff, 0xff}
	// Nested arrays that overflow the stack of the decoder.
	deepArray = append(bytes.Repeat([]byte{0x91}, 16<<20), 0xc0)
)

// ext returns an extension value with a one byte size.
func ext(extID int8, payload ...byte) []byte {
	return append([]byte{0xc7, byte(len(payload)), byte(extID)}, payload...)
}

func join(parts ...[]byte) []byte {
	return bytes.Join(parts, nil)
}

// nestedBoxErrors returns an error with errors nested in the fields.
func nestedBoxErrors(count int) []byte {
	value := []byte{0xc0}
	for range count {
		payload := join([]byte{0x81, 0x00, 0x91, 0x81, 0x06, 0x81, 0xa1, 'k'}, value)
		size := len(payload)
		value = join([]byte{0xc8, byte(size >> 8), byte(size), errorExtID}, payload)
	}
	return value
}

func TestSmallBuf_Check(t *testing.T) {
	cases := []struct {
		name string
		data []byte
		err  error
	}{
		{"nil", []byte{0xc0}, nil},
		{"a value after the first one", []byte{0xc0, 0xc1}, nil},
		{"empty containers", []byte{0x92, 0x90, 0x80}, nil},
		{"all sizes", join([]byte{0xdc, 0, 14}, []byte{0xcc, 1, 0xcd, 1, 2, 0xce, 1, 2, 3, 4},
			[]byte{0xcf, 1, 2, 3, 4, 5, 6, 7, 8, 0xe0, 0x7f}, []byte{0xd9, 1, 'a'},
			[]byte{0xda, 0, 1, 'a'}, []byte{0xdb, 0, 0, 0, 1, 'a'}, []byte{0xc4, 1, 'a'},
			[]byte{0xde, 0, 1, 1, 2}, []byte{0xdf, 0, 0, 0, 1, 1, 2}, []byte{0xa1, 'a'},
			[]byte{0xd4, 1, 1}, []byte{0xc9, 0, 0, 0, 1, 1, 1}), nil},
		{"the maximum nesting",
			append(bytes.Repeat([]byte{0x91}, maxMsgpackNesting), 0xc0), nil},
		{"the maximum nesting of errors", nestedBoxErrors(maxBoxErrorNesting), nil},

		{"no data", nil, errMsgpackTruncated},
		{"truncated length", []byte{0xdd, 0, 0, 0}, errMsgpackTruncated},
		{"truncated string", []byte{0xa2, 'a'}, errMsgpackTruncated},
		{"truncated array", []byte{0x92, 0xc0}, errMsgpackTruncated},
		{"truncated map", []byte{0x81, 0xc0}, errMsgpackTruncated},
		{"truncated ext", []byte{0xd5, 0x01, 0x00}, errMsgpackTruncated},
		{"huge array", hugeArray, errMsgpackTruncated},
		{"huge map", hugeMap, errMsgpackTruncated},
		{"huge array in an error", ext(errorExtID, join([]byte{0x81, 0x00}, hugeArray)...),
			errMsgpackTruncated},
		{"unknown code", []byte{0x91, 0xc1}, errMsgpackCode},
		{"too many nested values",
			append(bytes.Repeat([]byte{0x91}, maxMsgpackNesting+1), 0xc0), errMsgpackNesting},
		{"too many nested errors", nestedBoxErrors(maxBoxErrorNesting + 1), errMsgpackNesting},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := smallBuf{b: tc.data}
			_, err := buf.Check()
			if tc.err == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.err)
			}
			require.Zero(t, buf.Offset())
		})
	}
}

// DecodeMapLen reads a map from a payload of an extension value, so a payload in
// another format must not be available for it.
func TestSmallBuf_ReadByte_extAsMap(t *testing.T) {
	binary := ext(2, join(hugeMap, make([]byte, 11))...)
	valid := ext(99, 0x81, 0x01, 0x02)

	cases := []struct {
		name  string
		data  []byte
		err   error
		value any
	}{
		{"binary payload", binary, errMsgpackExtAsMap, map[int]int(nil)},
		{"malformed value after the map", ext(99, 0x81, 0x01, 0x02, 0xdd), nil,
			map[int]int{1: 2}},
		{"ext in a payload", ext(99, join([]byte{0x81, 0x01}, binary)...),
			errMsgpackExtAsMap, map[int]map[int]int(nil)},
		{"empty payload", join(ext(99), hugeMap), errMsgpackExtAsMap, map[int]int(nil)},
		{"empty payload with a long size", join([]byte{0xc8, 0, 0, 99}, hugeMap),
			errMsgpackExtAsMap, map[int]int(nil)},
		{"empty payload in a payload", ext(99, 0x81, 0x01, 0xc7, 0x00, 99),
			errMsgpackExtAsMap, map[int]map[int]int(nil)},
		{"MessagePack payload", valid, nil, map[int]int{1: 2}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The first element makes sure that positions are not relative.
			buf := smallBuf{b: join([]byte{0x92}, binary, tc.data)}
			require.NoError(t, buf.CheckLast())

			for range 2 {
				d := getDecoder(&buf)
				_, err := d.DecodeArrayLen()
				require.NoError(t, err)
				require.NoError(t, d.Skip())

				value := reflect.New(reflect.TypeOf(tc.value))
				err = d.Decode(value.Interface())
				if tc.err != nil {
					require.ErrorIs(t, err, tc.err)
				} else {
					require.NoError(t, err)
					require.Equal(t, tc.value, value.Elem().Interface())
				}

				require.NoError(t, buf.Seek(0))
			}
		})
	}
}

// An extension value with an empty payload is still available for its decoder.
func TestSmallBuf_Check_emptyExt(t *testing.T) {
	data := join([]byte{0xc0, 0x93}, ext(99), ext(100), []byte{0x05})
	buf := smallBuf{b: data}
	require.NoError(t, buf.Seek(1))
	require.NoError(t, buf.CheckLast())
	require.Equal(t, 1, buf.Offset())

	d := getDecoder(&buf)
	l, err := d.DecodeArrayLen()
	require.NoError(t, err)
	require.Equal(t, 3, l)

	for _, expected := range []int8{99, 100} {
		extID, extLen, err := d.DecodeExtHeader()
		require.NoError(t, err)
		require.Equal(t, expected, extID)
		require.Zero(t, extLen)
	}

	value, err := d.DecodeInt()
	require.NoError(t, err)
	require.Equal(t, 5, value)
	require.Zero(t, buf.Len())
}

// An index of an interned string is still available for its decoder.
func TestSmallBuf_Check_internedString(t *testing.T) {
	type item struct {
		Value string `msgpack:",intern"`
	}

	var items []item
	for i := range 600 {
		items = append(items, item{fmt.Sprintf("string %d", i%300)})
	}
	data, err := msgpack.Marshal(items)
	require.NoError(t, err)

	buf := smallBuf{b: data}
	require.NoError(t, buf.CheckLast())

	var decoded []item
	require.NoError(t, getDecoder(&buf).Decode(&decoded))
	require.Equal(t, items, decoded)

	// But it is not a map.
	for _, value := range [][]byte{{0xd4, 0x80, 0xdf}, {0xc7, 0x01, 0x80, 0xdf}} {
		buf = smallBuf{b: join([]byte{0x92}, value, []byte{0xcf}, make([]byte, 8))}
		require.NoError(t, buf.CheckLast())
		require.ErrorContains(t, getDecoder(&buf).Decode(&[]map[string]any{}),
			"decoding map length")
	}
}

func TestDecodeHeader_malformed(t *testing.T) {
	cases := map[string][]byte{
		"huge map":      hugeMap,
		"nested values": join([]byte{0x81, 0x7f}, deepArray),
		"huge array":    join([]byte{0x81, 0x7f}, hugeArray),
	}

	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			buf := smallBuf{b: data}
			_, _, err := decodeHeader(msgpack.NewDecoder(&buf), &buf)
			require.Error(t, err)
		})
	}
}

func TestReadWatchEvent_malformed(t *testing.T) {
	prefix := []byte{0x82, byte(iproto.IPROTO_EVENT_KEY), 0xa1, 'k',
		byte(iproto.IPROTO_EVENT_DATA)}
	cases := map[string][]byte{
		"huge array":     join(prefix, hugeArray),
		"huge map":       join(prefix, hugeMap),
		"nested values":  join(prefix, deepArray),
		"unhashable key": join(prefix, []byte{0x81, 0x90, 0x01}),
	}

	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := readWatchEvent(&smallBuf{b: data})
			require.Error(t, err)
		})
	}

	event, err := readWatchEvent(&smallBuf{b: join(prefix, []byte{0x01})})
	require.NoError(t, err)
	require.Equal(t, connWatchEvent{key: "k", value: int8(1)}, event)
}

func TestScramble_shortSalt(t *testing.T) {
	// A decoder of base64 ignores line breaks.
	for _, salt := range []string{"", "\n\n\n\n", "AAAA"} {
		_, err := scramble(salt, "password")
		require.ErrorContains(t, err, "unexpected salt size")
	}
}

func TestRecoverDecode_otherPanic(t *testing.T) {
	for _, value := range []any{"other", errors.New("other")} {
		require.PanicsWithValue(t, value, func() {
			var err error
			defer recoverDecode(&err)
			panic(value)
		})
	}
	require.Panics(t, func() {
		var err error
		defer recoverDecode(&err)
		var values map[int]int
		values[1] = 1
	})
}

// Everything that passes the check is decoded without huge allocations, an
// overflow of the stack and panics. The first two kill the process, so the test
// does not need to check them.
func FuzzSmallBuf_Check(f *testing.F) {
	f.Add(nestedBoxErrors(2))
	f.Add(hugeArray)
	f.Add([]byte{0x81, 0x90, 0x01})
	f.Add(join(ext(99), hugeMap))
	f.Add(ext(2, join(hugeMap, make([]byte, 11))...))
	f.Add(ext(99, 0x81, 0x01, 0x02))
	f.Add([]byte{0x91, 0x82, 0xa1, 'a', 0xc7, 0, 1, 0x80, 0xcb, 1, 2, 3, 4, 5, 6, 7, 8})

	f.Fuzz(func(t *testing.T, data []byte) {
		buf := smallBuf{b: data}
		if err := buf.CheckLast(); err != nil {
			// Without extension values the check is not stricter than the
			// decoder. The nesting limit is not reachable by such inputs.
			if len(data) < maxMsgpackNesting && !slices.ContainsFunc(data, msgpcode.IsExt) {
				require.Error(t, msgpack.NewDecoder(bytes.NewReader(data)).Skip())
			}
			return
		}

		for _, dst := range []any{
			new(any), new([]any), new(map[string]any), new([]map[string]any),
			new(map[any]any), new(map[string]string), new(BoxError), new([]BoxError),
			new([]Space), new([]Index), new([]ColumnMetaData), new(SQLInfo),
		} {
			require.NoError(t, buf.Seek(0))
			d := getDecoder(&buf)
			_ = decodeTypedData(d, dst)
		}

		require.NoError(t, buf.Seek(0))
		_, _ = decodeBoxError(getDecoder(&buf))
		require.NoError(t, buf.Seek(0))
		_, _ = readWatchEvent(&buf)
		resp := baseResponse{buf: smallBuf{b: data}}
		_, _ = resp.Decode()
	})
}

func BenchmarkSmallBuf_Check(b *testing.B) {
	data, err := msgpack.Marshal(benchmarkTuples())
	require.NoError(b, err)

	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		buf := smallBuf{b: data}
		if err := buf.CheckLast(); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkTuples() []any {
	tuples := make([]any, 0, 1000)
	for i := range 1000 {
		tuples = append(tuples, []any{i, "a string value", math.Pi, true, nil,
			map[string]any{"key": i}, []any{1, 2, 3}})
	}
	return tuples
}

func BenchmarkBaseResponse_Decode(b *testing.B) {
	data, err := msgpack.Marshal(map[uint8]any{uint8(iproto.IPROTO_DATA): benchmarkTuples()})
	require.NoError(b, err)

	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		resp := baseResponse{buf: smallBuf{b: data}}
		if _, err := resp.Decode(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBaseResponse_DecodeTyped(b *testing.B) {
	type tuple struct {
		_msgpack struct{} `msgpack:",asArray"` //nolint:unused
		ID       int
		Name     string
		Value    float64
		Flag     bool
	}
	tuples := make([]tuple, 1000)
	for i := range tuples {
		tuples[i] = tuple{ID: i, Name: "a string value", Value: math.Pi}
	}
	data, err := msgpack.Marshal(map[uint8]any{uint8(iproto.IPROTO_DATA): tuples})
	require.NoError(b, err)

	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		resp := baseResponse{buf: smallBuf{b: data}}
		var res []tuple
		if err := resp.DecodeTyped(&res); err != nil {
			b.Fatal(err)
		}
	}
}

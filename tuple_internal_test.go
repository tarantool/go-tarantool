package tarantool

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	// The bodies are captured from Tarantool 3.8.2.
	twoTuplesBody = "8230dd00000002c705076a9201a161c705076a9202a16260816a9282a46e616d65a26964a4" +
		"74797065a8756e7369676e656483a474797065a6737472696e67a46e616d65a46e616d65ab69735f" +
		"6e756c6c61626c65c3"
	positionBody = "8330dd00000001c705076a9201a16160816a9282a46e616d65a26964a474797065a8756e73" +
		"69676e656483a474797065a6737472696e67a46e616d65a46e616d65ab69735f6e756c6c61626c65" +
		"c335a36b5145"
	noFieldsBody = "8230dd00000001c705076c9201a17860816c90"
	noTuplesBody = "8230dd000000006080"
	plainBody    = "8130dd000000029201a1619202a162"
	// The formats key goes before the data, tuples have different formats and
	// a long format id: {0x60: {0: [], 300: [{name: "id"}]},
	// 0x30: [ext(0, [1]), ext(300, [2]), 3]}.
	mixedBody = "8260820090cd012c9181a46e616d65a269643093c70307009101c70507cd012c910203"
)

var twoFieldsFormat = TupleFormat{
	{Id: 0, Name: "id", Type: "unsigned"},
	{Id: 1, Name: "name", Type: "string", IsNullable: true},
}

func hexBody(t *testing.T, data string) []byte {
	t.Helper()

	body, err := hex.DecodeString(data)
	require.NoError(t, err)
	return body
}

func selectResponse(t *testing.T, body []byte) *SelectResponse {
	t.Helper()

	resp, err := NewSelectRequest(1).Response(Header{}, bytes.NewReader(body))
	require.NoError(t, err)
	selectResp, ok := resp.(*SelectResponse)
	require.True(t, ok)
	return selectResp
}

func TestResponse_tupleFormats_untyped(t *testing.T) {
	cases := []struct {
		name     string
		body     string
		expected []any
	}{
		{"two tuples", twoTuplesBody, []any{[]any{int8(1), "a"}, []any{int8(2), "b"}}},
		{"position", positionBody, []any{[]any{int8(1), "a"}}},
		{"no fields", noFieldsBody, []any{[]any{int8(1), "x"}}},
		{"no tuples", noTuplesBody, []any{}},
		{"plain", plainBody, []any{[]any{int8(1), "a"}, []any{int8(2), "b"}}},
		{"mixed", mixedBody, []any{[]any{int8(1)}, []any{int8(2)}, int8(3)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := hexBody(t, tc.body)
			base, err := DecodeBaseResponse(Header{}, bytes.NewReader(body))
			require.NoError(t, err)

			for _, resp := range []Response{base, selectResponse(t, body)} {
				data, err := resp.Decode()
				require.NoError(t, err)
				require.Equal(t, tc.expected, data)
			}
		})
	}
}

func TestResponse_tupleFormats_typed(t *testing.T) {
	type row struct {
		_msgpack struct{} `msgpack:",as_array"` //nolint:unused
		ID       uint
		Name     string
	}

	resp := selectResponse(t, hexBody(t, twoTuplesBody))

	// The same response must be decodable several times.
	for range 2 {
		var rows []row
		require.NoError(t, resp.DecodeTyped(&rows))
		require.Equal(t, []row{{ID: 1, Name: "a"}, {ID: 2, Name: "b"}}, rows)

		var tuples []FormattedTuple
		require.NoError(t, resp.DecodeTyped(&tuples))
		require.Equal(t, []FormattedTuple{
			{Fields: []any{int8(1), "a"}, Format: twoFieldsFormat},
			{Fields: []any{int8(2), "b"}, Format: twoFieldsFormat},
		}, tuples)

		var pointers []*FormattedTuple
		require.NoError(t, resp.DecodeTyped(&pointers))
		require.Len(t, pointers, 2)
		require.Equal(t, tuples[1], *pointers[1])

		data, err := resp.Decode()
		require.NoError(t, err)
		require.Equal(t, []any{[]any{int8(1), "a"}, []any{int8(2), "b"}}, data)
	}
}

func TestResponse_tupleFormats_typedOnly(t *testing.T) {
	body := hexBody(t, twoTuplesBody)
	base, err := DecodeBaseResponse(Header{}, bytes.NewReader(body))
	require.NoError(t, err)

	for _, resp := range []Response{base, selectResponse(t, body)} {
		var tuples []FormattedTuple
		require.NoError(t, resp.DecodeTyped(&tuples))
		require.Len(t, tuples, 2)
		require.Equal(t, twoFieldsFormat, tuples[1].Format)
	}
}

// partialDecoder reads only a length of the data.
type partialDecoder struct {
	count int
}

func (p *partialDecoder) DecodeMsgpack(d *msgpack.Decoder) error {
	var err error
	p.count, err = d.DecodeArrayLen()
	return err
}

// emptyDecoder does not read the data at all.
type emptyDecoder struct{}

func (*emptyDecoder) DecodeMsgpack(*msgpack.Decoder) error {
	return nil
}

func TestResponse_tupleFormats_partialDecoder(t *testing.T) {
	for name, data := range map[string]string{
		"two tuples": twoTuplesBody,
		"position":   positionBody,
		"no tuples":  noTuplesBody,
		"plain":      plainBody,
	} {
		t.Run(name, func(t *testing.T) {
			body := hexBody(t, data)
			base, err := DecodeBaseResponse(Header{}, bytes.NewReader(body))
			require.NoError(t, err)

			for _, resp := range []Response{base, selectResponse(t, body)} {
				rows, err := resp.Decode()
				require.NoError(t, err)

				var partial partialDecoder
				require.NoError(t, resp.DecodeTyped(&partial))
				require.Equal(t, len(rows), partial.count)
				require.NoError(t, resp.DecodeTyped(&emptyDecoder{}))
			}
		})
	}
}

func TestResponse_tupleFormats_invalidPayload(t *testing.T) {
	for name, body := range map[string]string{
		"next tuple as a field": "823092c70307009201c7030700059060810090",
		"trailing bytes":        "823091c70507009101608060810090",
		"not array":             "823091d60700a2616260810090",
		"empty":                 "823091d4070060810090",
		"huge length":           "823091c7070700dd7fffffff0160810090",
	} {
		t.Run(name, func(t *testing.T) {
			resp := selectResponse(t, hexBody(t, body))
			_, err := resp.Decode()
			require.Error(t, err)
			var tuples []FormattedTuple
			require.Error(t, resp.DecodeTyped(&tuples))
		})
	}
}

func TestResponse_tupleFormats_differentFormats(t *testing.T) {
	var res struct {
		_msgpack struct{} `msgpack:",as_array"`
		First    FormattedTuple
		Second   FormattedTuple
		Third    int
	}
	resp := selectResponse(t, hexBody(t, mixedBody))
	require.NoError(t, resp.DecodeTyped(&res))
	require.Equal(t, FormattedTuple{Fields: []any{int8(1)}, Format: TupleFormat{}}, res.First)
	require.Equal(t, FormattedTuple{
		Fields: []any{int8(2)},
		Format: TupleFormat{{Name: "id"}},
	}, res.Second)
	require.Equal(t, 3, res.Third)
}

func TestResponse_tupleFormats_position(t *testing.T) {
	resp := selectResponse(t, hexBody(t, positionBody))

	var tuples []FormattedTuple
	require.NoError(t, resp.DecodeTyped(&tuples))
	require.Len(t, tuples, 1)

	pos, err := resp.Pos()
	require.NoError(t, err)
	require.Equal(t, []byte("kQE"), pos)
}

func TestResponse_tupleFormats_withoutFormats(t *testing.T) {
	var tuples []FormattedTuple
	require.NoError(t, selectResponse(t, hexBody(t, plainBody)).DecodeTyped(&tuples))
	require.Equal(t, []FormattedTuple{
		{Fields: []any{int8(1), "a"}},
		{Fields: []any{int8(2), "b"}},
	}, tuples)
}

func TestResponse_tupleFormats_unknownFormat(t *testing.T) {
	const body = "823091d507019060810090"

	resp := selectResponse(t, hexBody(t, body))
	for range 2 {
		var tuples []FormattedTuple
		require.EqualError(t, resp.DecodeTyped(&tuples), "unknown tuple format id 1")
		_, err := resp.Decode()
		require.EqualError(t, err, "unknown tuple format id 1")
	}
}

func TestResponse_tupleFormats_invalidFormats(t *testing.T) {
	const body = "823091d50701906081a16190"

	var tuples []FormattedTuple
	err := selectResponse(t, hexBody(t, body)).DecodeTyped(&tuples)
	require.ErrorContains(t, err, "failed to decode tuple formats: ")
}

func TestResponse_tupleFormats_truncated(t *testing.T) {
	for _, data := range []string{twoTuplesBody, positionBody, mixedBody} {
		body := hexBody(t, data)
		for size := 1; size < len(body); size++ {
			var tuples []FormattedTuple
			require.Error(t, selectResponse(t, body[:size]).DecodeTyped(&tuples),
				"size %d", size)
		}
	}
}

func TestSmallBuf_unwrapTuples_noDictionary(t *testing.T) {
	body := hexBody(t, "813091d5070190")
	buf := smallBuf{b: bytes.Clone(body)}
	require.NoError(t, buf.unwrapTuples(true))
	require.Equal(t, body, buf.b)
}

func TestSmallBuf_unwrapTuples_offset(t *testing.T) {
	prefix := []byte{0xce, 0x01, 0x02}
	buf := smallBuf{b: append(bytes.Clone(prefix), hexBody(t, twoTuplesBody)...), p: 3}
	require.NoError(t, buf.unwrapTuples(true))
	require.Equal(t, prefix, buf.b[:3])
	require.Equal(t, 3, buf.p)
	require.Equal(t, hexBody(t, plainBody)[1:], buf.b[4:len(plainBody)/2+3])
}

// skipValue must handle all MessagePack types in the same way as the decoder.
func TestSkipValue_types(t *testing.T) {
	long := func(size int) []any { return make([]any, size) }
	bigMap := func(size int) map[int]any {
		res := make(map[int]any, size)
		for i := range size {
			res[i] = i
		}
		return res
	}
	values := []any{
		nil, true, false, 1, -1, uint8(200), uint16(1), uint32(1), uint64(1),
		int8(-100), int16(1), int32(1), int64(1), float32(1.5), 1.5,
		"", "abc", string(make([]byte, 100)), string(make([]byte, 1000)),
		string(make([]byte, 70000)),
		[]byte{1}, make([]byte, 1000), make([]byte, 70000),
		long(0), long(3), long(100), long(70000),
		bigMap(0), bigMap(3), bigMap(100), bigMap(70000),
		[]any{map[string]any{"a": []any{1, "b"}}, 2},
	}
	for _, size := range []int{1, 2, 4, 8, 16, 0, 3, 300, 70000} {
		var buf bytes.Buffer
		require.NoError(t, msgpack.NewEncoder(&buf).EncodeExtHeader(100, size))
		buf.Write(make([]byte, size))
		values = append(values, msgpack.RawMessage(buf.Bytes()))
	}
	for _, value := range values {
		data, err := msgpack.Marshal(value)
		require.NoError(t, err)

		var tuples []extTuple
		pos, ok := skipValue(append(data, 0xc1), 0, &tuples)
		require.True(t, ok, "%T", value)
		require.Equal(t, len(data), pos, "%T", value)
		require.Empty(t, tuples)

		_, ok = skipValue(data[:len(data)-1], 0, nil)
		require.False(t, ok, "%T", value)
	}
}

func TestFormattedTuple_access(t *testing.T) {
	format := TupleFormat{{Name: "id"}, {Id: 1}, {Id: 2, Name: "missing"}}
	tuple := FormattedTuple{Fields: []any{1, 2}, Format: format}

	value, ok := tuple.Get("id")
	require.True(t, ok)
	require.Equal(t, 1, value)

	for _, name := range []string{"missing", "unknown"} {
		_, ok = tuple.Get(name)
		require.False(t, ok, name)
	}

	require.Equal(t, map[string]any{"id": 1}, tuple.Map())
	require.Empty(t, FormattedTuple{}.Map())
}

func TestFormattedTuple_msgpack(t *testing.T) {
	for _, tuple := range []FormattedTuple{
		{},
		{Fields: []any{int8(1), "a"}, Format: twoFieldsFormat},
	} {
		data, err := msgpack.Marshal(tuple)
		require.NoError(t, err)

		var fields []any
		require.NoError(t, msgpack.Unmarshal(data, &fields))
		require.Len(t, fields, len(tuple.Fields))

		// A format is a part of a response, not of a tuple.
		var decoded FormattedTuple
		require.NoError(t, msgpack.Unmarshal(data, &decoded))
		require.Len(t, decoded.Fields, len(tuple.Fields))
		require.Nil(t, decoded.Format)
	}

	var tuple FormattedTuple
	require.ErrorContains(t, msgpack.Unmarshal([]byte{0xa1, 'a'}, &tuple),
		"failed to decode a tuple: ")
}

func TestFormattedTuple_msgpack_integers(t *testing.T) {
	data, err := msgpack.Marshal(FormattedTuple{Fields: []any{
		int8(1), int16(300), int32(1), int64(2), int8(-1), uint8(3), 4,
	}})
	require.NoError(t, err)
	require.Equal(t, "9701cd012c0102ffcc0304", hex.EncodeToString(data))
}

func FuzzSmallBuf_unwrapTuples(f *testing.F) {
	for _, data := range []string{twoTuplesBody, positionBody, noFieldsBody, mixedBody} {
		body, err := hex.DecodeString(data)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(body)
	}
	f.Fuzz(func(_ *testing.T, body []byte) {
		buf := smallBuf{b: bytes.Clone(body)}
		_ = buf.unwrapTuples(true)
	})
}

func BenchmarkSelectResponse_DecodeTyped(b *testing.B) {
	for _, bench := range []struct{ name, body string }{
		{"plain", plainBody},
		{"formats", twoTuplesBody},
	} {
		b.Run(bench.name, func(b *testing.B) {
			body, err := hex.DecodeString(bench.body)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for range b.N {
				var res [][]any
				buf := &smallBuf{b: bytes.Clone(body)}
				resp, err := NewSelectRequest(1).Response(Header{}, buf)
				if err != nil {
					b.Fatal(err)
				}
				if err := resp.DecodeTyped(&res); err != nil {
					b.Fatal(err)
				}
				resp.Release()
			}
		})
	}
}

func TestResponse_tupleFormats_nested(t *testing.T) {
	// The body is captured from Tarantool 3.8.2: the result is a tuple,
	// a table {k = {tuple, 5}} and a tuple without field names.
	const body = "8230dd00000003c705076a9201a16181a16b92c705076a9202a16205c705076c9201a178" +
		"60826a9282a46e616d65a26964a474797065a8756e7369676e656483a474797065a6737472696e67" +
		"a46e616d65a46e616d65ab69735f6e756c6c61626c65c36c90"

	resp, err := NewCallRequest("ret").Response(Header{}, bytes.NewReader(hexBody(t, body)))
	require.NoError(t, err)

	type nested struct {
		_msgpack struct{} `msgpack:",as_array"` //nolint:unused
		Tuple    FormattedTuple
		Number   int
	}
	var res struct {
		_msgpack struct{} `msgpack:",as_array"`
		First    FormattedTuple
		Second   map[string]nested
		Third    FormattedTuple
	}
	require.NoError(t, resp.DecodeTyped(&res))
	require.Equal(t, FormattedTuple{Fields: []any{int8(1), "a"}, Format: twoFieldsFormat},
		res.First)
	require.Equal(t, map[string]nested{"k": {
		Tuple:  FormattedTuple{Fields: []any{int8(2), "b"}, Format: twoFieldsFormat},
		Number: 5,
	}}, res.Second)
	require.Equal(t, FormattedTuple{Fields: []any{int8(1), "x"}, Format: TupleFormat{}},
		res.Third)

	data, err := resp.Decode()
	require.NoError(t, err)
	require.Equal(t, []any{
		[]any{int8(1), "a"},
		map[any]any{"k": []any{[]any{int8(2), "b"}, int8(5)}},
		[]any{int8(1), "x"},
	}, data)
}

func TestCallRequest_tupleArgs(t *testing.T) {
	tuple := FormattedTuple{Fields: []any{1, "z"}, Format: twoFieldsFormat}
	noNames := FormattedTuple{Fields: []any{4}, Format: TupleFormat{}}
	args := []any{tuple, 5, map[string]any{"k": noNames}, &tuple}

	cases := []struct {
		name      string
		supported bool
		args      any
		expected  string
	}{
		{"supported", true, args,
			"83" + "22a166" + "2194" +
				"c90000000507" + "00" + "9201a17a" + // The first tuple.
				"05" +
				"81a16b" + "c90000000307" + "01" + "9104" + // The nested tuple.
				"c90000000507" + "00" + "9201a17a" + // The same format.
				"6082" +
				"00" + "92" + "82a46e616d65a26964a474797065a8756e7369676e6564" +
				"83a46e616d65a46e616d65a474797065a6737472696e67ab69735f6e756c6c61626c65c3" +
				"01" + "90"},
		{"unsupported", false, args,
			"82" + "22a166" + "2194" + "9201a17a" + "05" + "81a16b9104" + "9201a17a"},
		{"no formats", true, []any{FormattedTuple{Fields: []any{1}}, 2}, "82" + "22a166" + "2192910102"},
		{"list of arguments", true, tuple, "82" + "22a166" + "21" + "9201a17a"},
		{"nil", true, nil, "82" + "22a166" + "2190"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := smallWBuf{b: []byte{0xff}}
			buf.tupleArgs.supported = tc.supported
			req := NewCallRequest("f").Args(tc.args)
			require.NoError(t, req.Body(nil, msgpack.NewEncoder(&buf)))
			require.Equal(t, "ff"+tc.expected, hex.EncodeToString(buf.b))
			require.Equal(t, tupleArgs{supported: tc.supported}, buf.tupleArgs)
		})
	}

	t.Run("other writer", func(t *testing.T) {
		var buf bytes.Buffer
		require.NoError(t, NewCallRequest("f").Args(args).Body(nil, msgpack.NewEncoder(&buf)))
		require.Equal(t, cases[1].expected, hex.EncodeToString(buf.Bytes()))
	})
}

func TestDeclaredProtocolInfo(t *testing.T) {
	dml := iproto.IPROTO_FEATURE_DML_TUPLE_EXTENSION
	ret := iproto.IPROTO_FEATURE_CALL_RET_TUPLE_EXTENSION
	base := clientProtocolInfo.Clone()

	require.NotContains(t, base.Features, dml)
	require.NotContains(t, base.Features, ret)
	require.Equal(t, base, declaredProtocolInfo(ProtocolInfo{}))
	// Features that are declared by default or are not supported by the
	// connector do not change the result.
	require.Equal(t, base, declaredProtocolInfo(ProtocolInfo{
		Version: 100,
		Features: []iproto.Feature{
			iproto.IPROTO_FEATURE_WATCHERS,
			iproto.IPROTO_FEATURE_FETCH_SNAPSHOT_CURSOR,
		},
	}))

	info := declaredProtocolInfo(ProtocolInfo{Features: []iproto.Feature{dml, dml}})
	require.Equal(t, append(base.Clone().Features, dml), info.Features)
	require.Equal(t, base.Version, info.Version)
	require.NotContains(t, clientProtocolInfo.Features, dml)

	info = declaredProtocolInfo(ProtocolInfo{Features: []iproto.Feature{ret, ret}})
	require.Equal(t, append(base.Clone().Features, ret), info.Features)
	require.Equal(t, base.Version, info.Version)
	require.NotContains(t, clientProtocolInfo.Features, ret)
}

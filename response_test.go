package tarantool_test

import (
	"bytes"
	"io"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/tarantool/go-tarantool/v3"
)

func encodeResponseData(t *testing.T, data any) io.Reader {
	t.Helper()

	buf := bytes.NewBuffer([]byte{})
	enc := msgpack.NewEncoder(buf)

	require.NoError(t, enc.EncodeMapLen(1))
	require.NoError(t, enc.EncodeUint8(uint8(iproto.IPROTO_DATA)))
	require.NoError(t, enc.Encode([]any{data}))

	return buf
}

func TestDecodeBaseResponse(t *testing.T) {
	tests := []struct {
		name   string
		header tarantool.Header
		body   any
	}{
		{
			"test1",
			tarantool.Header{},
			nil,
		},
		{
			"test2",
			tarantool.Header{RequestId: 123},
			[]byte{'v', '2'},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := tarantool.DecodeBaseResponse(tt.header, encodeResponseData(t, tt.body))
			require.NoError(t, err)
			require.Equal(t, tt.header, res.Header())

			got, err := res.Decode()
			require.NoError(t, err)
			require.Equal(t, []any{tt.body}, got)
		})
	}
}

func TestBaseResponseRelease(t *testing.T) {
	header := tarantool.Header{RequestId: 123}
	buf := []byte{'v', '3'}

	resp, err := tarantool.DecodeBaseResponse(header, encodeResponseData(t, buf))
	require.NoError(t, err)

	data, err := resp.Decode()
	require.NoError(t, err)
	require.Equal(t, resp.Header(), header)
	require.Equal(t, []any{buf}, data)

	resp.Release()

	data, err = resp.Decode()
	require.NoError(t, err)
	require.Equal(t, []any(nil), data)
}

func TestSelectResponseRelease(t *testing.T) {
	header := tarantool.Header{RequestId: 123}
	buf := []byte{'v', '3'}
	req := tarantool.NewSelectRequest(nil)

	resp, err := req.Response(header, encodeResponseData(t, buf))
	require.NoError(t, err)

	data, err := resp.Decode()
	require.NoError(t, err)
	require.Equal(t, resp.Header(), header)
	require.Equal(t, []any{buf}, data)

	resp.Release()

	selResp, ok := resp.(*tarantool.SelectResponse)
	require.True(t, ok)
	require.Equal(t, tarantool.SelectResponse{}, *selResp)
}

func TestSelectResponseReleaseReuse(t *testing.T) {
	req := tarantool.NewSelectRequest(nil)

	header1 := tarantool.Header{RequestId: 100}
	buf1 := []byte{'d', 'a', 't', 'a', '1'}
	resp1, err := req.Response(header1, encodeResponseData(t, buf1))
	require.NoError(t, err)

	data1, err := resp1.Decode()
	require.NoError(t, err)
	require.Equal(t, []any{buf1}, data1)

	resp1.Release()

	header2 := tarantool.Header{RequestId: 200}
	buf2 := []byte{'d', 'a', 't', 'a', '2'}
	resp2, err := req.Response(header2, encodeResponseData(t, buf2))
	require.NoError(t, err)

	data2, err := resp2.Decode()
	require.NoError(t, err)
	require.Equal(t, []any{buf2}, data2)
	require.Equal(t, header2, resp2.Header())
	require.Equal(t, []any{buf2}, data2)
}

func TestSelectResponseReleaseMultipleObjects(t *testing.T) {
	req := tarantool.NewSelectRequest(nil)

	header1 := tarantool.Header{RequestId: 1}
	buf1 := []byte{'o', 'n', 'e'}
	resp1, err := req.Response(header1, encodeResponseData(t, buf1))
	require.NoError(t, err)

	header2 := tarantool.Header{RequestId: 2}
	buf2 := []byte{'t', 'w', 'o'}
	resp2, err := req.Response(header2, encodeResponseData(t, buf2))
	require.NoError(t, err)

	data1, err := resp1.Decode()
	require.NoError(t, err)
	require.Equal(t, []any{buf1}, data1)

	data2, err := resp2.Decode()
	require.NoError(t, err)
	require.Equal(t, []any{buf2}, data2)

	resp1.Release()
	resp2.Release()

	header3 := tarantool.Header{RequestId: 3}
	buf3 := []byte{'t', 'h', 'r', 'e', 'e'}
	resp3, err := req.Response(header3, encodeResponseData(t, buf3))
	require.NoError(t, err)

	data3, err := resp3.Decode()
	require.NoError(t, err)
	require.Equal(t, []any{buf3}, data3)
	require.Equal(t, header3, resp3.Header())
}

func TestExecuteResponseRelease(t *testing.T) {
	req := tarantool.NewExecuteRequest(insertQuery)

	header := tarantool.Header{RequestId: 123}
	buf := []byte{'v', '3'}
	resp, err := req.Response(header, encodeResponseData(t, buf))

	require.NoError(t, err)
	require.NotNil(t, resp)

	resp.Release()

	execResp, ok := resp.(*tarantool.ExecuteResponse)
	require.True(t, ok)
	require.Equal(t, tarantool.ExecuteResponse{}, *execResp)
}

func TestExecuteResponseReleaseReuse(t *testing.T) {
	req := tarantool.NewExecuteRequest(insertQuery)

	header1 := tarantool.Header{RequestId: 100}
	buf1 := []byte{'d', 'a', 't', 'a', '1'}
	resp1, err := req.Response(header1, encodeResponseData(t, buf1))
	require.NoError(t, err)

	data1, err := resp1.Decode()
	require.NoError(t, err)
	require.Equal(t, []any{buf1}, data1)

	resp1.Release()

	header2 := tarantool.Header{RequestId: 200}
	buf2 := []byte{'d', 'a', 't', 'a', '2'}
	resp2, err := req.Response(header2, encodeResponseData(t, buf2))
	require.NoError(t, err)

	data2, err := resp2.Decode()
	require.NoError(t, err)
	require.Equal(t, []any{buf2}, data2)
	require.Equal(t, header2, resp2.Header())
	require.Equal(t, []any{buf2}, data2)
}

func TestPrepareResponseRelease(t *testing.T) {
	req := tarantool.NewPrepareRequest(insertQuery)

	header := tarantool.Header{RequestId: 123}
	buf := []byte{'v', '3'}
	resp, err := req.Response(header, encodeResponseData(t, buf))

	require.NoError(t, err)
	require.NotNil(t, resp)

	resp.Release()

	prepResp, ok := resp.(*tarantool.PrepareResponse)
	require.True(t, ok)
	require.Equal(t, tarantool.PrepareResponse{}, *prepResp)
}

func TestPrepareResponseReleaseReuse(t *testing.T) {
	req := tarantool.NewPrepareRequest(insertQuery)

	header1 := tarantool.Header{RequestId: 100}
	buf1 := []byte{'d', 'a', 't', 'a', '1'}
	resp1, err := req.Response(header1, encodeResponseData(t, buf1))
	require.NoError(t, err)

	data1, err := resp1.Decode()
	require.NoError(t, err)
	require.Equal(t, []any{buf1}, data1)

	resp1.Release()

	header2 := tarantool.Header{RequestId: 200}
	buf2 := []byte{'d', 'a', 't', 'a', '2'}
	resp2, err := req.Response(header2, encodeResponseData(t, buf2))
	require.NoError(t, err)

	data2, err := resp2.Decode()
	require.NoError(t, err)
	require.Equal(t, []any{buf2}, data2)
	require.Equal(t, header2, resp2.Header())
	require.Equal(t, []any{buf2}, data2)
}

// A malformed response must not crash the client. Some of the cases exhaust the
// memory or overflow the stack without checks, so the whole test process dies.
func TestResponse_malformedBody(t *testing.T) {
	hugeArray := []byte{0xdd, 0xff, 0xff, 0xff, 0xff}
	hugeMap := []byte{0xdf, 0xff, 0xff, 0xff, 0xff}
	deepArray := append(bytes.Repeat([]byte{0x91}, 16<<20), 0xc0)
	body := func(key iproto.Key, value ...[]byte) []byte {
		return append([]byte{0x81, byte(key)}, bytes.Join(value, nil)...)
	}

	bodies := map[string][]byte{
		"huge body":           hugeMap,
		"huge data":           body(iproto.IPROTO_DATA, hugeArray),
		"huge map in data":    body(iproto.IPROTO_DATA, []byte{0x91}, hugeMap),
		"nested data":         body(iproto.IPROTO_DATA, deepArray),
		"unhashable key":      body(iproto.IPROTO_DATA, []byte{0x91, 0x81, 0x90, 0x01}),
		"huge error":          body(iproto.IPROTO_ERROR, []byte{0x81, 0x00}, hugeArray),
		"nil error":           body(iproto.IPROTO_ERROR, []byte{0x81, 0x00, 0xc0}),
		"nested unknown key":  body(0x7f, deepArray),
		"huge error in data":  body(iproto.IPROTO_DATA, []byte{0x91, 0xc7, 7, 3, 0x81, 0}, hugeArray),
		"huge ext":            body(iproto.IPROTO_DATA, []byte{0x91, 0xc9, 0xff, 0xff, 0xff, 0xff, 1}),
		"truncated data":      body(iproto.IPROTO_DATA, []byte{0x92, 0x01}),
		"unknown code":        body(iproto.IPROTO_DATA, []byte{0x91, 0xc1}),
		"unhashable ext keys": body(iproto.IPROTO_DATA, []byte{0x91, 0x82, 0x90, 1, 0x80, 2}),
	}
	untyped := map[string][]byte{
		"huge features": body(iproto.IPROTO_FEATURES, hugeArray),
		"nil features":  body(iproto.IPROTO_FEATURES, []byte{0xc0}),
	}

	header := tarantool.Header{Error: tarantool.ErrorNo}
	responses := map[string]func(t *testing.T, body []byte) tarantool.Response{
		"base": func(t *testing.T, body []byte) tarantool.Response {
			t.Helper()
			resp, err := tarantool.DecodeBaseResponse(header, bytes.NewReader(body))
			require.NoError(t, err)
			return resp
		},
		"select": func(t *testing.T, body []byte) tarantool.Response {
			t.Helper()
			resp, err := tarantool.NewSelectRequest(1).Response(header, bytes.NewReader(body))
			require.NoError(t, err)
			return resp
		},
		"execute": func(t *testing.T, body []byte) tarantool.Response {
			t.Helper()
			resp, err := tarantool.NewExecuteRequest("").Response(header, bytes.NewReader(body))
			require.NoError(t, err)
			return resp
		},
	}

	for respName, create := range responses {
		for name, body := range bodies {
			t.Run(respName+"/"+name, func(t *testing.T) {
				_, err := create(t, body).Decode()
				require.Error(t, err)

				var res []any
				require.Error(t, create(t, body).DecodeTyped(&res))
			})
		}
		for name, body := range untyped {
			t.Run(respName+"/"+name, func(t *testing.T) {
				_, err := create(t, body).Decode()
				require.Error(t, err)
			})
		}
	}
}

// A map is expected, but there is an extension value which looks like a map with
// 4294967295 elements.
func TestResponse_DecodeTyped_extAsMap(t *testing.T) {
	extValue := append([]byte{0xd8, 0x02, 0xdf, 0xff, 0xff, 0xff, 0xff}, make([]byte, 11)...)
	resp, err := tarantool.DecodeBaseResponse(tarantool.Header{},
		bytes.NewReader(append([]byte{0x81, byte(iproto.IPROTO_DATA), 0x91}, extValue...)))
	require.NoError(t, err)

	var res []map[string]any
	require.Error(t, resp.DecodeTyped(&res))
}

func TestResponse_DecodeTyped_unhashableKey(t *testing.T) {
	resp, err := tarantool.DecodeBaseResponse(tarantool.Header{},
		bytes.NewReader([]byte{0x81, byte(iproto.IPROTO_DATA), 0x81, 0x90, 0x01}))
	require.NoError(t, err)

	res := map[any]any{}
	require.ErrorContains(t, resp.DecodeTyped(&res), "unsupported type of a map key")
}

func TestExecuteResponse_nilSpan(t *testing.T) {
	body := []byte{0x81, byte(iproto.IPROTO_METADATA), 0x92,
		0x82, byte(iproto.IPROTO_FIELD_NAME), 0xa1, 'a', byte(iproto.IPROTO_FIELD_SPAN), 0xc0,
		0x82, byte(iproto.IPROTO_FIELD_SPAN), 0xc0, byte(iproto.IPROTO_FIELD_NAME), 0xa1, 'b',
	}
	resp, err := tarantool.NewExecuteRequest("").Response(tarantool.Header{},
		bytes.NewReader(body))
	require.NoError(t, err)

	execResp, ok := resp.(*tarantool.ExecuteResponse)
	require.True(t, ok)
	meta, err := execResp.MetaData()
	require.NoError(t, err)
	require.Equal(t, []tarantool.ColumnMetaData{
		{FieldName: "a", FieldSpan: "a"},
		{FieldName: "b", FieldSpan: "b"},
	}, meta)
}

func TestExecuteResponse_metadataType(t *testing.T) {
	for _, key := range []iproto.MetadataKey{
		iproto.IPROTO_FIELD_NAME, iproto.IPROTO_FIELD_TYPE, iproto.IPROTO_FIELD_COLL,
		iproto.IPROTO_FIELD_IS_NULLABLE, iproto.IPROTO_FIELD_IS_AUTOINCREMENT,
		iproto.IPROTO_FIELD_SPAN,
	} {
		body := []byte{0x81, byte(iproto.IPROTO_METADATA), 0x91, 0x81, byte(key), 0x01}
		resp, err := tarantool.NewExecuteRequest("").Response(tarantool.Header{},
			bytes.NewReader(body))
		require.NoError(t, err)

		_, err = resp.Decode()
		require.ErrorContains(t, err, "unexpected type")
	}
}

// A number of fields is a plain number in the old format of indexes.
func TestIndex_DecodeMsgpack_hugeFieldCount(t *testing.T) {
	var index tarantool.Index
	err := msgpack.Unmarshal([]byte{0x96, 0x01, 0x02, 0xa1, 'n', 0xa1, 't', 0x01,
		0xcf, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, &index)
	require.ErrorIs(t, err, io.EOF)
}

// Decoders of spaces and indexes read more values than there are in the array. Data
// after the body must not be available for them.
func TestResponse_DecodeTyped_dataAfterBody(t *testing.T) {
	hugeMap := []byte{0xdf, 0xff, 0xff, 0xff, 0xff}
	deepArray := append(bytes.Repeat([]byte{0x91}, 16<<20), 0xc0)

	index := []byte{0x81, byte(iproto.IPROTO_DATA), 0x91, 0x90, 0x00, 0x00, 0xa0, 0xa0}
	space := []byte{0x81, byte(iproto.IPROTO_DATA), 0x91, 0x90, 0x00}

	cases := map[string]struct {
		body []byte
		res  any
	}{
		"index": {append(index, hugeMap...), &[]tarantool.Index{}},
		"space": {append(space, deepArray...), &[]tarantool.Space{}},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			resp, err := tarantool.DecodeBaseResponse(tarantool.Header{},
				bytes.NewReader(tc.body))
			require.NoError(t, err)
			require.ErrorIs(t, resp.DecodeTyped(tc.res), io.EOF)
		})
	}
}

// The decoder panics on such values.
func TestResponse_DecodeTyped_unexpectedValue(t *testing.T) {
	data := func(value ...byte) []byte {
		return append([]byte{0x81, byte(iproto.IPROTO_DATA)}, value...)
	}
	duplicate := []byte{0x82, byte(iproto.IPROTO_DATA), 0x91, 0x01,
		byte(iproto.IPROTO_DATA), 0x91, 0x02}

	cases := map[string]struct {
		body []byte
		res  any
	}{
		"duplicate data":     {duplicate, &[]any{}},
		"duplicate key":      {data(0x91, 0x82, 0xa1, 'A', 1, 0xa1, 'A', 1), &[]struct{ A any }{}},
		"unexpected type":    {data(0x91, 0x81, 0xa1, 'A', 1), &[]struct{ A error }{}},
		"unhashable map key": {data(0x81, 0x90, 0x01), &map[any]any{}},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			resp, err := tarantool.DecodeBaseResponse(tarantool.Header{},
				bytes.NewReader(tc.body))
			require.NoError(t, err)
			require.Error(t, resp.DecodeTyped(tc.res))
		})
	}
}

type sequenceExt struct {
	values []any
}

// A decoder of a user's extension type may read MessagePack from the payload.
func TestResponse_userExt(t *testing.T) {
	const extID = 52

	msgpack.RegisterExtDecoder(extID, sequenceExt{},
		func(d *msgpack.Decoder, v reflect.Value, _ int) error {
			var values []any
			for range 2 {
				value, err := d.DecodeInterface()
				if err != nil {
					return err
				}
				values = append(values, value)
			}
			v.Set(reflect.ValueOf(sequenceExt{values}))
			return nil
		})
	defer msgpack.UnregisterExt(extID)

	cases := []struct {
		name     string
		payload  []byte
		expected []any
	}{
		{"map", []byte{0x80, 0x05}, []any{map[any]any{}, int8(5)}},
		{"nil", []byte{0xc0, 0x05}, []any{nil, int8(5)}},
		{"number", []byte{0x05, 0x90}, []any{int8(5), []any{}}},
		{"huge array", []byte{0xdd, 0xff, 0xff, 0xff, 0xff}, nil},
		{"huge array after a number", []byte{0x05, 0xdd, 0xff, 0xff, 0xff, 0xff}, nil},
		{"string after the payload", []byte{0x05, 0xa1}, nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := append([]byte{0x81, byte(iproto.IPROTO_DATA), 0x92,
				0xc7, byte(len(tc.payload)), extID}, tc.payload...)
			body = append(body, 0x07)

			resp, err := tarantool.DecodeBaseResponse(tarantool.Header{}, bytes.NewReader(body))
			require.NoError(t, err)

			data, err := resp.Decode()
			if tc.expected == nil {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []any{sequenceExt{tc.expected}, int8(7)}, data)
		})
	}
}

// A payload of a binary type must be the same even if it looks like MessagePack.
func TestResponse_userBinaryExt(t *testing.T) {
	const extID = 54

	type binaryExt struct{ data []byte }

	msgpack.RegisterExtDecoder(extID, binaryExt{},
		func(d *msgpack.Decoder, v reflect.Value, extLen int) error {
			data := make([]byte, extLen)
			if err := d.ReadFull(data); err != nil {
				return err
			}
			v.Set(reflect.ValueOf(binaryExt{data}))
			return nil
		})
	defer msgpack.UnregisterExt(extID)

	for _, payload := range [][]byte{{0xc7, 0x00, 0x05}, {0xd4, 0x80, 0x81}, {0xdd, 0xff, 0x01}} {
		body := append([]byte{0x81, byte(iproto.IPROTO_DATA), 0x92, 0xc7, 0x03, extID}, payload...)
		resp, err := tarantool.DecodeBaseResponse(tarantool.Header{},
			bytes.NewReader(append(body, 0x07)))
		require.NoError(t, err)

		data, err := resp.Decode()
		require.NoError(t, err)
		require.Equal(t, []any{binaryExt{payload}, int8(7)}, data)
	}
}

// bodyDoer returns a response with the body for any request.
type bodyDoer []byte

func (d bodyDoer) Do(req tarantool.Request) tarantool.Future {
	fut, err := tarantool.NewFutureWithResponse(req, tarantool.Header{}, bytes.NewReader(d))
	if err != nil {
		return tarantool.NewFutureWithErr(req, err)
	}
	return fut
}

func TestGetSchema_nilValues(t *testing.T) {
	_, err := tarantool.GetSchema(bodyDoer{0x81, byte(iproto.IPROTO_DATA), 0x91, 0xc0})
	require.ErrorContains(t, err, "nil space")
}

func TestBoxError_UnmarshalMsgpack_hugeStack(t *testing.T) {
	var boxErr tarantool.BoxError
	err := boxErr.UnmarshalMsgpack([]byte{0x81, 0x00, 0xdd, 0xff, 0xff, 0xff, 0xff})
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

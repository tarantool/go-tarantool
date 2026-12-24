package tarantool_test

import (
	"errors"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/test_helpers"
)

func connectCallRet(t *testing.T) *tarantool.Connection {
	t.Helper()

	test_helpers.SkipIfFeatureUnsupported(t, "tuple format in call and eval", 3, 0, 0)

	formatDialer := dialer
	formatDialer.RequiredProtocolInfo = tarantool.ProtocolInfo{
		Features: []iproto.Feature{iproto.IPROTO_FEATURE_CALL_RET_TUPLE_EXTENSION},
	}
	conn := test_helpers.ConnectWithValidation(t, formatDialer, opts)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

var userFormat = tarantool.TupleFormat{
	{Id: 0, Name: "id", Type: "unsigned"},
	{Id: 1, Name: "name", Type: "string", IsNullable: true},
}

const newUserTuple = `
	local function user(id, name)
		return box.tuple.new({id, name}, {format = {
			{'id', 'unsigned'}, {'name', 'string', is_nullable = true},
		}})
	end
`

func TestTupleFormat_callResult(t *testing.T) {
	conn := connectCallRet(t)

	const expr = newUserTuple + `
		return user(1, 'a'), {list = {user(2, 'b'), 5, user(3)}}, box.tuple.new({4}), {6}
	`
	resp, err := conn.Do(tarantool.NewEvalRequest(expr)).GetResponse()
	require.NoError(t, err)
	defer resp.Release()

	type entry struct {
		_msgpack struct{} `msgpack:",as_array"` //nolint:unused
		First    tarantool.FormattedTuple
		Number   int
		Last     *tarantool.FormattedTuple
	}
	var result struct {
		_msgpack struct{} `msgpack:",as_array"`
		User     tarantool.FormattedTuple
		Nested   map[string]entry
		NoFields tarantool.FormattedTuple
		Table    tarantool.FormattedTuple
	}
	require.NoError(t, resp.DecodeTyped(&result))
	require.Equal(t, tarantool.FormattedTuple{
		Fields: []any{int8(1), "a"}, Format: userFormat,
	}, result.User)
	list := result.Nested["list"]
	require.Equal(t, map[string]any{"id": int8(2), "name": "b"}, list.First.Map())
	require.Equal(t, 5, list.Number)
	require.NotNil(t, list.Last)
	require.Equal(t, userFormat, list.Last.Format)
	require.Equal(t, tarantool.TupleFormat{}, result.NoFields.Format)
	// It is a table, not a tuple.
	require.Equal(t, tarantool.FormattedTuple{Fields: []any{int8(6)}}, result.Table)

	// An untyped result does not depend on formats.
	data, err := resp.Decode()
	require.NoError(t, err)
	plainConn := test_helpers.ConnectWithValidation(t, dialer, opts)
	defer func() { _ = plainConn.Close() }()
	plainData, err := plainConn.Do(tarantool.NewEvalRequest(expr)).Get()
	require.NoError(t, err)
	require.Equal(t, plainData, data)
}

func TestTupleFormat_callResult_manyFormats(t *testing.T) {
	conn := connectCallRet(t)

	// There are enough formats to have ids of different length.
	const count = 300
	var tuples [][]tarantool.FormattedTuple
	require.NoError(t, conn.Do(tarantool.NewEvalRequest(`
		local res = {}
		for i = 1, ... do
			local format = {{name = 'field' .. i, type = 'any'}}
			res[i] = box.tuple.new({string.rep('x', i)}, {format = format})
		end
		return res
	`).Args([]any{count})).GetTyped(&tuples))
	require.Len(t, tuples, 1)
	require.Len(t, tuples[0], count)
	for i, tuple := range tuples[0] {
		require.Len(t, tuple.Format, 1)
		require.Equal(t, "field"+strconv.Itoa(i+1), tuple.Format[0].Name)
		require.Len(t, tuple.Fields[0], i+1)
	}
}

func TestTupleFormat_callArgs(t *testing.T) {
	test_helpers.SkipIfFeatureUnsupported(t, "tuple format in arguments", 3, 0, 0)

	// The feature does not have to be required.
	conn := test_helpers.ConnectWithValidation(t, dialer, opts)
	defer func() { _ = conn.Close() }()

	alice := tarantool.FormattedTuple{Fields: []any{1, "Alice"}, Format: userFormat}
	noName := tarantool.FormattedTuple{Fields: []any{2}, Format: userFormat}
	other := tarantool.FormattedTuple{
		Fields: []any{"x", alice},
		Format: tarantool.TupleFormat{{Name: "value"}, {Name: "nested", Type: "any"}},
	}
	// describe returns names of fields for a tuple and a type for others.
	const describe = `
		local function describe(v)
			if box.tuple.is(v) then
				local res = {}
				for _, field in ipairs(v:format()) do
					table.insert(res, field.name .. ':' .. tostring(field.type) ..
						':' .. tostring(field.is_nullable))
				end
				return res
			end
			return type(v)
		end
	`
	format := []any{"id:unsigned:nil", "name:string:true"}

	cases := []struct {
		name     string
		expr     string
		args     any
		expected []any
	}{
		{"tuple", "local a = ... return describe(a), a.id, a.name",
			[]any{alice}, []any{format, int8(1), "Alice"}},
		{"pointer", "local a = ... return describe(a), a.name",
			[]any{&alice}, []any{format, "Alice"}},
		{"nil pointer", "local a = ... return describe(a), a == nil",
			[]any{(*tarantool.FormattedTuple)(nil)}, []any{"cdata", true}},
		{"short tuple", "local a = ... return describe(a), a.id, a.name",
			[]any{noName}, []any{format, int8(2), nil}},
		{"the same format", "local a, b = ... return a.id, b.id",
			[]any{alice, noName}, []any{int8(1), int8(2)}},
		{"different formats", "local a, b, c = ... return a.name, b.value, c, b.nested",
			[]any{alice, other, 5}, []any{"Alice", "x", int8(5), []any{int8(1), "Alice"}}},
		{"empty format", "local a = ... return describe(a), a[1]",
			[]any{tarantool.FormattedTuple{Fields: []any{7}, Format: tarantool.TupleFormat{}}},
			[]any{[]any{}, int8(7)}},
		{"nil format", "local a = ... return describe(a), a[1]",
			[]any{tarantool.FormattedTuple{Fields: []any{7}}}, []any{"table", int8(7)}},
		{"typed slice", "local a, b = ... return a.id, b.id",
			[]tarantool.FormattedTuple{alice, noName}, []any{int8(1), int8(2)}},
		{"list of arguments", "local a, b = ... return a, b",
			alice, []any{int8(1), "Alice"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data, err := conn.Do(tarantool.NewEvalRequest(describe + tc.expr).Args(tc.args)).Get()
			require.NoError(t, err)
			require.Equal(t, tc.expected, data)
		})
	}
}

// Tarantool passes nested tuples of arguments as is, so check that they are
// returned with the same formats.
func TestTupleFormat_roundTrip(t *testing.T) {
	conn := connectCallRet(t)

	type args struct {
		_msgpack struct{} `msgpack:",as_array"` //nolint:unused
		Tuple    tarantool.FormattedTuple
		Nested   map[string][]tarantool.FormattedTuple
		Text     string
	}
	expected := args{
		Tuple: tarantool.FormattedTuple{Fields: []any{int8(1), "a"}, Format: userFormat},
		Nested: map[string][]tarantool.FormattedTuple{"list": {
			{Fields: []any{int8(2), nil}, Format: userFormat},
			{Fields: []any{string(make([]byte, 70000))}, Format: tarantool.TupleFormat{
				{Name: "data", Type: "string"},
			}},
			{Fields: []any{int8(3)}, Format: tarantool.TupleFormat{}},
			{Fields: []any{int8(4)}},
		}},
		Text: "text",
	}

	for name, req := range map[string]tarantool.Request{
		"eval": tarantool.NewEvalRequest("return ...").Args(expected),
		"call": tarantool.NewCallRequest("unpack").Args([]any{expected}),
	} {
		t.Run(name, func(t *testing.T) {
			// Send several requests to reuse buffers.
			for range 5 {
				var actual args
				require.NoError(t, conn.Do(req).GetTyped(&actual))
				require.Equal(t, expected, actual)
			}
		})
	}
}

type brokenArg struct{}

func (brokenArg) EncodeMsgpack(*msgpack.Encoder) error {
	return errors.New("broken argument")
}

// A failed encoding must not affect next requests.
func TestTupleFormat_callArgs_encodeError(t *testing.T) {
	test_helpers.SkipIfFeatureUnsupported(t, "tuple format in arguments", 3, 0, 0)

	singleOpts := opts
	singleOpts.Concurrency = 1
	conn := test_helpers.ConnectWithValidation(t, dialer, singleOpts)
	defer func() { _ = conn.Close() }()

	alice := tarantool.FormattedTuple{Fields: []any{1, "Alice"}, Format: userFormat}
	broken := tarantool.FormattedTuple{Fields: []any{brokenArg{}}, Format: tarantool.TupleFormat{}}
	for range 3 {
		for _, args := range [][]any{{alice, brokenArg{}}, {alice, broken}} {
			_, err := conn.Do(tarantool.NewEvalRequest("return 1").Args(args)).Get()
			require.ErrorContains(t, err, "broken argument")
		}

		data, err := conn.Do(tarantool.NewEvalRequest("return ...").Args([]any{1, 2})).Get()
		require.NoError(t, err)
		require.Equal(t, []any{int8(1), int8(2)}, data)

		data, err = conn.Do(tarantool.NewEvalRequest("local a = ... return a.name").
			Args([]any{alice})).Get()
		require.NoError(t, err)
		require.Equal(t, []any{"Alice"}, data)

		// Tuples in other requests are always encoded as arrays.
		_, err = conn.Do(tarantool.NewReplaceRequest("test").Tuple(alice)).Get()
		require.NoError(t, err)
	}
	_, err := conn.Do(tarantool.NewDeleteRequest("test").Key([]any{1})).Get()
	require.NoError(t, err)
}

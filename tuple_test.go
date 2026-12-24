package tarantool_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/test_helpers"
)

const formatSpace = "schematest"

// dialerWithFeatures returns a dialer that requires the protocol features.
func dialerWithFeatures(features ...iproto.Feature) tarantool.Dialer {
	featuresDialer := dialer
	featuresDialer.RequiredProtocolInfo = tarantool.ProtocolInfo{Features: features}
	return featuresDialer
}

func skipIfTupleFormatUnsupported(t *testing.T) {
	t.Helper()

	test_helpers.SkipIfFeatureUnsupported(t, "tuple format in responses", 3, 0, 0)
}

func requireSchematestFormat(t *testing.T, format tarantool.TupleFormat) {
	t.Helper()

	require.Len(t, format, 7)
	require.Equal(t, tarantool.Field{Id: 0, Name: "name0", Type: "unsigned"}, format[0])
	require.Equal(t, tarantool.Field{Id: 2, Name: "name2", Type: "string"}, format[2])
	require.Equal(t, tarantool.Field{Id: 6, Name: "nullable", Type: "any", IsNullable: true},
		format[6])
}

func TestTupleFormat_dml(t *testing.T) {
	skipIfTupleFormatUnsupported(t)

	conn := test_helpers.ConnectWithValidation(t,
		dialerWithFeatures(iproto.IPROTO_FEATURE_DML_TUPLE_EXTENSION), opts)
	defer func() { _ = conn.Close() }()

	const id = uint(11449)
	key := []any{id}
	tuple := func(name string) []any {
		return []any{id, uint(1), name, uint(3), uint(4), "five", nil, "last"}
	}
	ops := tarantool.NewOperations().Assign(2, "updated")
	selectReq := tarantool.NewSelectRequest(formatSpace).Key(key)

	// The requests are executed one by one.
	cases := []struct {
		name string
		req  tarantool.Request
		// name2 is an expected value of the field, there should be no tuples
		// in the response if it is empty.
		name2 string
	}{
		{"insert", tarantool.NewInsertRequest(formatSpace).Tuple(tuple("inserted")), "inserted"},
		{"select", selectReq, "inserted"},
		{"replace", tarantool.NewReplaceRequest(formatSpace).Tuple(tuple("replaced")), "replaced"},
		{"update", tarantool.NewUpdateRequest(formatSpace).Key(key).Operations(ops), "updated"},
		{"upsert", tarantool.NewUpsertRequest(formatSpace).
			Tuple(tuple("upserted")).Operations(ops), ""},
		{"delete", tarantool.NewDeleteRequest(formatSpace).Key(key), "updated"},
		{"select nothing", selectReq, ""},
	}
	defer func() {
		_, _ = conn.Do(tarantool.NewDeleteRequest(formatSpace).Key(key)).Get()
	}()

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := conn.Do(tc.req).GetResponse()
			require.NoError(t, err)
			defer resp.Release()

			var tuples []tarantool.FormattedTuple
			require.NoError(t, resp.DecodeTyped(&tuples))
			data, err := resp.Decode()
			require.NoError(t, err)

			if tc.name2 == "" {
				require.Empty(t, data)
				require.Empty(t, tuples)
				return
			}

			require.Len(t, data, 1)
			fields, ok := data[0].([]any)
			require.True(t, ok)
			require.Len(t, fields, 8)
			require.Equal(t, tc.name2, fields[2])

			require.Len(t, tuples, 1)
			require.Equal(t, fields, tuples[0].Fields)
			requireSchematestFormat(t, tuples[0].Format)
			name2, ok := tuples[0].Get("name2")
			require.True(t, ok)
			require.Equal(t, tc.name2, name2)
		})
	}
}

// A tuple from a response can be used in a request.
func TestTupleFormat_dml_sendBack(t *testing.T) {
	skipIfTupleFormatUnsupported(t)

	conn := test_helpers.ConnectWithValidation(t,
		dialerWithFeatures(iproto.IPROTO_FEATURE_DML_TUPLE_EXTENSION), opts)
	defer func() { _ = conn.Close() }()

	const id = uint(11450)
	defer func() {
		_, _ = conn.Do(tarantool.NewDeleteRequest(formatSpace).Key([]any{id})).Get()
	}()

	var inserted, replaced []tarantool.FormattedTuple
	tuple := []any{id, uint(1), "two", uint(300), uint(70000), "five", nil, -1}
	require.NoError(t, conn.Do(tarantool.NewInsertRequest(formatSpace).
		Tuple(tuple)).GetTyped(&inserted))
	require.Len(t, inserted, 1)
	require.NoError(t, conn.Do(tarantool.NewReplaceRequest(formatSpace).
		Tuple(inserted[0])).GetTyped(&replaced))
	require.Equal(t, inserted[0].Format, replaced[0].Format)
	require.EqualValues(t, 1, replaced[0].Fields[1])
}

func TestTupleFormat_dml_position(t *testing.T) {
	skipIfTupleFormatUnsupported(t)

	conn := test_helpers.ConnectWithValidation(t,
		dialerWithFeatures(iproto.IPROTO_FEATURE_DML_TUPLE_EXTENSION), opts)
	defer func() { _ = conn.Close() }()

	req := tarantool.NewSelectRequest("test_perf").Limit(1).FetchPos(true)

	var ids []any
	for range 2 {
		resp, err := conn.Do(req).GetResponse()
		require.NoError(t, err)

		var tuples []tarantool.FormattedTuple
		require.NoError(t, resp.DecodeTyped(&tuples))
		require.Len(t, tuples, 1)
		id, ok := tuples[0].Get("id")
		require.True(t, ok)
		ids = append(ids, id)

		selectResp, ok := resp.(*tarantool.SelectResponse)
		require.True(t, ok)
		pos, err := selectResp.Pos()
		require.NoError(t, err)
		require.NotEmpty(t, pos)
		req = req.After(pos)
		resp.Release()
	}
	require.NotEqual(t, ids[0], ids[1])
}

func TestTupleFormat_dml_customDecoder(t *testing.T) {
	skipIfTupleFormatUnsupported(t)

	conn := test_helpers.ConnectWithValidation(t,
		dialerWithFeatures(iproto.IPROTO_FEATURE_DML_TUPLE_EXTENSION), opts)
	defer func() { _ = conn.Close() }()

	// The schema is decoded by custom decoders from tuples with formats.
	schema, err := tarantool.GetSchema(conn)
	require.NoError(t, err)
	require.Contains(t, schema.Spaces, formatSpace)
	require.Equal(t, "name2", schema.Spaces[formatSpace].FieldsById[2].Name)
	require.Contains(t, schema.Spaces[formatSpace].Indexes, "primary")
}

func TestTupleFormat_dml_notRequired(t *testing.T) {
	conn := test_helpers.ConnectWithValidation(t, dialer, opts)
	defer func() { _ = conn.Close() }()

	var tuples []tarantool.FormattedTuple
	req := tarantool.NewSelectRequest(uint32(281)).Limit(1)
	require.NoError(t, conn.Do(req).GetTyped(&tuples))
	require.Len(t, tuples, 1)
	require.NotEmpty(t, tuples[0].Fields)
	require.Nil(t, tuples[0].Format)
}

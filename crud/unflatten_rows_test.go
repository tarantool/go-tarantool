package crud_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/crud"
)

func TestUnflattenRows_unexpectedTuple(t *testing.T) {
	format := []any{map[any]any{"name": "id"}, map[any]any{"name": "name"}}

	objects, err := crud.UnflattenRows([]any{[]any{1, "a"}, []any{2}}, format)
	require.NoError(t, err)
	require.Equal(t, []crud.MapObject{{"id": 1, "name": "a"}, {"id": 2}}, objects)

	_, err = crud.UnflattenRows([]any{[]any{1, "a", true}}, format)
	require.ErrorContains(t, err, "a tuple has 3 fields")

	_, err = crud.UnflattenRows([]any{"tuple"}, format)
	require.ErrorContains(t, err, "got a tuple of type string")
}

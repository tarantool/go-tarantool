package bootscript

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestQuote(t *testing.T) {
	cases := map[string]struct{ in, out string }{
		"empty":            {"", `""`},
		"plain":            {"a b'c", `"a b'c"`},
		"double quotes":    {`a"b`, `"a\"b"`},
		"backslash":        {`a\nb\`, `"a\\nb\\"`},
		"line breaks":      {"a\r\nb", `"a\013\010b"`},
		"null and a digit": {"\x001", `"\0001"`},
		"non-ASCII":        {"ы", `"\209\139"`},
		"invalid UTF-8":    {"\xff", `"\255"`},
		"long bracket":     {"]]--[[", `"]]--[["`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.out, quote(tc.in))
		})
	}
}

type mode string

func TestLiteral(t *testing.T) {
	cases := map[string]struct {
		in  any
		out string
	}{
		"nil":              {nil, "box.NULL"},
		"bool":             {true, "true"},
		"int":              {-1, "-1"},
		"int8":             {int8(math.MinInt8), "-128"},
		"int16":            {int16(1), "1"},
		"int32":            {int32(1), "1"},
		"large int64":      {int64(math.MinInt64), "-9223372036854775808LL"},
		"exact int64":      {int64(1) << 53, "9007199254740992"},
		"uint":             {uint(1), "1"},
		"uint8":            {uint8(255), "255"},
		"uint16":           {uint16(1), "1"},
		"uint32":           {uint32(1), "1"},
		"large uint64":     {uint64(math.MaxUint64), "18446744073709551615ULL"},
		"float32":          {float32(0.1), "0.1"},
		"float64":          {0.1, "0.1"},
		"large float64":    {math.MaxFloat64, "1.7976931348623157e+308"},
		"string":           {"a\"b", `"a\"b"`},
		"named string":     {mode("a"), `"a"`},
		"slice":            {[]any{1, nil, "a"}, `{1, box.NULL, "a"}`},
		"slice of strings": {[]string{"a", "b"}, `{"a", "b"}`},
		"nil slice":        {[]int(nil), "{}"},
		"map": {
			map[string]any{"b": 1, "a": 2, "end": 3},
			`{["a"] = 2, ["b"] = 1, ["end"] = 3}`,
		},
		"nested": {
			[]map[string]any{{"uri": "a", "params": map[string]any{"b": []int{1}}}},
			`{{["params"] = {["b"] = {1}}, ["uri"] = "a"}}`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			out, err := literal(tc.in, "option", 0)
			require.NoError(t, err)
			require.Equal(t, tc.out, out)
		})
	}
}

func TestLiteral_unsupported(t *testing.T) {
	loop := map[string]any{}
	loop["a"] = loop

	cases := map[string]struct {
		in   any
		path string
	}{
		"NaN":                     {math.NaN(), `"option"`},
		"infinity":                {math.Inf(1), `"option"`},
		"negative infinity":       {float32(math.Inf(-1)), `"option"`},
		"complex":                 {complex(1, 1), `"option"`},
		"duration":                {time.Second, `"option"`},
		"bytes":                   {[]byte("a"), `"option"`},
		"struct":                  {struct{}{}, `"option"`},
		"pointer":                 {new(int), `"option"`},
		"function":                {func() {}, `"option"`},
		"array":                   {[1]int{1}, `"option"`},
		"map with integer keys":   {map[int]any{1: 1}, `"option"`},
		"map of strings":          {map[string]string{}, `"option"`},
		"nested":                  {map[string]any{"a": []any{1, math.NaN()}}, `"option.a[1]"`},
		"value containing itself": {loop, "nested too deeply"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := literal(tc.in, "option", 0)
			require.ErrorContains(t, err, tc.path)
		})
	}
}

// TestLiteral_evaluated checks how Tarantool itself reads the literals.
func TestLiteral_evaluated(t *testing.T) {
	var all strings.Builder
	for i := range 256 {
		all.WriteByte(byte(i))
		all.WriteByte('0')
	}

	value, err := literal(map[string]any{
		"int64":  int64(math.MinInt64),
		"uint64": uint64(math.MaxUint64),
		"float":  1e-7,
		"slice":  []any{nil, all.String()},
	}, "option", 0)
	require.NoError(t, err)

	script := "local v = " + value + `
assert(v.int64 == -9223372036854775807LL - 1)
assert(v.uint64 == -1ULL)
assert(v.float == 1 / 10000000)
assert(#v.slice == 2 and v.slice[1] == nil)
io.stdout:write(v.slice[2])
os.exit(0)
`
	out, err := runScript(t, []byte(script))
	require.NoError(t, err, out)
	require.Equal(t, all.String(), out)
}

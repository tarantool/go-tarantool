package bootscript

import (
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// maxDepth limits the nesting of values, so that a value that contains itself
// is an error and not an endless recursion.
const maxDepth = 32

// maxExactInt is the largest number such that all the integers up to it are
// exact as a Lua number.
const maxExactInt = 1 << 53

// quote returns a Lua string literal. Everything besides printable ASCII is
// escaped, so any sequence of bytes is preserved.
func quote(s string) string {
	var b strings.Builder

	b.WriteByte('"')

	for i := range len(s) {
		switch char := s[i]; {
		case char == '"' || char == '\\':
			b.WriteByte('\\')
			b.WriteByte(char)
		case char < ' ' || char > '~':
			// Three digits, because the next character can be a digit too.
			fmt.Fprintf(&b, "\\%03d", char)
		default:
			b.WriteByte(char)
		}
	}

	b.WriteByte('"')

	return b.String()
}

// literal returns a Lua literal of a value. The path is a name of the option
// for error messages.
func literal(value any, path string, depth int) (string, error) {
	if depth > maxDepth {
		return "", fmt.Errorf("box.cfg option %q is nested too deeply", path)
	}

	switch value := value.(type) {
	case nil:
		// In contrast to nil, it does not make a hole in an array. For box.cfg
		// it means the default value.
		return "box.NULL", nil
	case map[string]any:
		return mapLiteral(value, path, depth)
	case time.Duration:
		return "", fmt.Errorf("box.cfg option %q is a time.Duration, use a number of seconds", path)
	case []byte:
		return "", fmt.Errorf("box.cfg option %q is a []byte, use a string", path)
	}

	// Named types, such as `type Mode string`, are supported too.
	switch v := reflect.ValueOf(value); v.Kind() {
	case reflect.Bool:
		return strconv.FormatBool(v.Bool()), nil
	case reflect.String:
		return quote(v.String()), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return intLiteral(v.Int()), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Uintptr:
		return uintLiteral(v.Uint()), nil
	case reflect.Float32:
		return floatLiteral(v.Float(), 32, path)
	case reflect.Float64:
		return floatLiteral(v.Float(), 64, path)
	case reflect.Slice:
		return sliceLiteral(v, path, depth)
	default:
		return "", fmt.Errorf("box.cfg option %q has an unsupported type %T", path, value)
	}
}

func intLiteral(v int64) string {
	s := strconv.FormatInt(v, 10)
	if v > maxExactInt || v < -maxExactInt {
		return s + "LL"
	}

	return s
}

func uintLiteral(v uint64) string {
	s := strconv.FormatUint(v, 10)
	if v > maxExactInt {
		return s + "ULL"
	}

	return s
}

func floatLiteral(v float64, bits int, path string) (string, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "", fmt.Errorf("box.cfg option %q is not a finite number: %v", path, v)
	}

	// The shortest form for the type: float32(0.1) is 0.1.
	return strconv.FormatFloat(v, 'g', -1, bits), nil
}

func sliceLiteral(v reflect.Value, path string, depth int) (string, error) {
	items := make([]string, 0, v.Len())

	for i := range v.Len() {
		item, err := literal(v.Index(i).Interface(), fmt.Sprintf("%s[%d]", path, i), depth+1)
		if err != nil {
			return "", err
		}

		items = append(items, item)
	}

	return "{" + strings.Join(items, ", ") + "}", nil
}

func mapLiteral(m map[string]any, path string, depth int) (string, error) {
	items := make([]string, 0, len(m))

	for _, key := range sortedKeys(m) {
		item, err := literal(m[key], path+"."+key, depth+1)
		if err != nil {
			return "", err
		}

		items = append(items, fmt.Sprintf("[%s] = %s", quote(key), item))
	}

	return "{" + strings.Join(items, ", ") + "}", nil
}

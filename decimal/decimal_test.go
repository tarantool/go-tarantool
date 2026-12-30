package decimal_test

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"reflect"
	"slices"
	"testing"
	"testing/iotest"
	"time"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"
	"github.com/vmihailenco/msgpack/v5"

	. "github.com/tarantool/go-tarantool/v3"
	. "github.com/tarantool/go-tarantool/v3/decimal"
	"github.com/tarantool/go-tarantool/v3/test_helpers"
)

var isDecimalSupported = false

var server = "127.0.0.1:3013"
var dialer = NetDialer{
	Address:  server,
	User:     "test",
	Password: "test",
}
var opts = Opts{
	Timeout: 5 * time.Second,
}

func skipIfDecimalUnsupported(t *testing.T) {
	t.Helper()

	if isDecimalSupported == false {
		t.Skip("Skipping test for Tarantool without decimal support in msgpack")
	}
}

var space = "testDecimal"
var index = "primary"

type TupleDecimal struct {
	number Decimal
}

func (t *TupleDecimal) EncodeMsgpack(e *msgpack.Encoder) error {
	if err := e.EncodeArrayLen(1); err != nil {
		return err
	}
	return e.EncodeValue(reflect.ValueOf(&t.number))
}

func (t *TupleDecimal) DecodeMsgpack(d *msgpack.Decoder) error {
	var err error
	var l int
	if l, err = d.DecodeArrayLen(); err != nil {
		return err
	}
	if l != 1 {
		return fmt.Errorf("Array length doesn't match: %d", l)
	}

	res, err := d.DecodeInterface()
	if err != nil {
		return err
	}

	if dec, ok := res.(Decimal); !ok {
		return fmt.Errorf("decimal doesn't match")
	} else {
		t.number = dec
	}
	return nil
}

var benchmarkSamples = []struct {
	numString string
	mpBuf     string
	fixExt    bool
}{
	{"0.7", "d501017c", true},
	{"0.3", "d501013c", true},
	{"0.00000000000000000000000000000000000001", "d501261c", true},
	{"0.00000000000000000000000000000000000009", "d501269c", true},
	{"-18.34", "d6010201834d", true},
	{"-108.123456789", "d701090108123456789d", true},
	{"-11111111111111111111111111111111111111", "c7150100011111111111111111111111111111111111111d",
		false},
}

var correctnessSamples = []struct {
	numString string
	mpBuf     string
	fixExt    bool
}{
	{"100", "c7030100100c", false},
	{"0.1", "d501011c", true},
	{"-0.1", "d501011d", true},
	{"0.0000000000000000000000000000000000001", "d501251c", true},
	{"-0.0000000000000000000000000000000000001", "d501251d", true},
	{"0.00000000000000000000000000000000000001", "d501261c", true},
	{"-0.00000000000000000000000000000000000001", "d501261d", true},
	{"1", "d501001c", true},
	{"-1", "d501001d", true},
	{"0", "d501000c", true},
	{"-0", "d501000c", true},
	{"0.01", "d501021c", true},
	{"0.001", "d501031c", true},
	{"99999999999999999999999999999999999999", "c7150100099999999999999999999999999999999999999c",
		false},
	{"-99999999999999999999999999999999999999", "c7150100099999999999999999999999999999999999999d",
		false},
	{"-12.34", "d6010201234d", true},
	{"12.34", "d6010201234c", true},
	{"1.4", "c7030101014c", false},
	{"2.718281828459045", "c70a010f02718281828459045c", false},
	{"-2.718281828459045", "c70a010f02718281828459045d", false},
	{"3.141592653589793", "c70a010f03141592653589793c", false},
	{"-3.141592653589793", "c70a010f03141592653589793d", false},
	{"1234567891234567890.0987654321987654321", "c7150113012345678912345678900987654321987654321c",
		false},
	{"-1234567891234567890.0987654321987654321",
		"c7150113012345678912345678900987654321987654321d", false},
}

var correctnessDecodeSamples = []struct {
	numString string
	mpBuf     string
	fixExt    bool
}{
	{"1e2", "d501fe1c", true},
	{"1e33", "c70301d0df1c", false},
	{"1.1e31", "c70301e2011c", false},
	{"13e-2", "c7030102013c", false},
	{"-1e3", "d501fd1d", true},
}

// There is a difference between encoding result from a raw string and from
// decimal.Decimal. It's expected because decimal.Decimal simplifies decimals:
// 0.00010000 -> 0.0001

var rawSamples = []struct {
	numString string
	mpBuf     string
	fixExt    bool
}{
	{"0.000000000000000000000000000000000010", "c7030124010c", false},
	{"0.010", "c7030103010c", false},
	{"123.456789000000000", "c70b010f0123456789000000000c", false},
}

var decimalSamples = []struct {
	numString string
	mpBuf     string
	fixExt    bool
}{
	{"0.000000000000000000000000000000000010", "d501231c", true},
	{"0.010", "d501021c", true},
	{"123.456789000000000", "c7060106123456789c", false},
}

func TestMPEncodeDecode(t *testing.T) {
	for _, testcase := range benchmarkSamples {
		t.Run(testcase.numString, func(t *testing.T) {
			decNum, err := NewDecimalFromString(testcase.numString)
			require.NoError(t, err)
			var buf []byte
			tuple := TupleDecimal{number: decNum}
			buf, err = msgpack.Marshal(&tuple)
			require.NoError(t, err,
				"Failed to msgpack.Encoder decimal number '%s' to a MessagePack buffer",
				testcase.numString)
			var v TupleDecimal
			err = msgpack.Unmarshal(buf, &v)
			require.NoError(t, err, "Failed to decode MessagePack buffer '%x' to a decimal number", buf)
			require.True(t, decNum.Equal(v.number.Decimal), "Decimal numbers are not equal")
		})
	}
}

var lengthSamples = []struct {
	numString string
	length    int
}{
	{"0.010", 2},
	{"0.01", 1},
	{"-0.1", 1},
	{"0.1", 1},
	{"0", 1},
	{"00.1", 1},
	{"100", 3},
	{"0100", 3},
	{"+1", 1},
	{"-1", 1},
	{"1", 1},
	{"-12.34", 4},
	{"123.456789000000000", 18},
}

func TestGetNumberLength(t *testing.T) {
	for _, testcase := range lengthSamples {
		t.Run(testcase.numString, func(t *testing.T) {
			l := GetNumberLength(testcase.numString)
			require.Equal(t, testcase.length, l, "Length is wrong")
		})
	}

	require.Equal(t, 0, GetNumberLength(""), "Length is wrong for empty string")
	require.Equal(t, 1, GetNumberLength("0"), "Length is wrong for '0'")
	require.Equal(t, 2, GetNumberLength("10"), "Length is wrong for '10'")
}

func TestEncodeStringToBCDIncorrectNumber(t *testing.T) {
	referenceErrMsg := "number contains more than one point"
	var numString = "0.1.0"
	buf, err := EncodeStringToBCD(numString)
	require.Error(t, err, "no error on encoding a string with incorrect number")
	require.Nil(t, buf, "buf is not nil on encoding of a string with double points")
	require.EqualError(t, err, referenceErrMsg,
		"wrong error message on encoding of a string double points")

	referenceErrMsg = "length of number is zero"
	numString = ""
	buf, err = EncodeStringToBCD(numString)
	require.Error(t, err, "no error on encoding of an empty string")
	require.Nil(t, buf, "buf is not nil on encoding of an empty string")
	require.EqualError(t, err, referenceErrMsg, "wrong error message on encoding of an empty string")

	referenceErrMsg = "failed to convert symbol 'a' to a digit"
	numString = "0.1a"
	buf, err = EncodeStringToBCD(numString)
	require.Error(t, err, "no error on encoding of a string number with non-digit symbol")
	require.Nil(t, buf, "buf is not nil on encoding of a string number with non-digit symbol")
	require.EqualError(t, err, referenceErrMsg,
		"wrong error message on encoding of a string number with non-digit symbol")
}

func TestEncodeMaxNumber(t *testing.T) {
	referenceErrMsg := "msgpack: decimal number is bigger than maximum " +
		"supported number (10^38 - 1)"
	decNum := decimal.New(1, DecimalPrecision) // // 10^DecimalPrecision
	tuple := TupleDecimal{number: NewDecimal(decNum)}
	_, err := msgpack.Marshal(&tuple)
	require.Error(t, err,
		"It is possible to msgpack.Encoder a number unsupported by Tarantool")
	require.EqualError(t, err, referenceErrMsg,
		"Incorrect error message on attempt to msgpack.Encoder number unsupported")
}

func TestEncodeMinNumber(t *testing.T) {
	referenceErrMsg := "msgpack: decimal number is lesser than minimum " +
		"supported number (-10^38 - 1)"
	two := decimal.NewFromInt(2)
	decNum := decimal.New(1, DecimalPrecision).Neg().Sub(two) // -10^DecimalPrecision - 2
	tuple := TupleDecimal{number: NewDecimal(decNum)}
	_, err := msgpack.Marshal(&tuple)
	require.Error(t, err,
		"It is possible to msgpack.Encoder a number unsupported by Tarantool")
	require.EqualError(t, err, referenceErrMsg,
		"Incorrect error message on attempt to msgpack.Encoder number unsupported")
}

func benchmarkMPEncodeDecode(b *testing.B, src decimal.Decimal) {
	b.Helper()

	b.ResetTimer()

	var v TupleDecimal
	var buf []byte
	var err error
	for i := 0; i < b.N; i++ {
		tuple := TupleDecimal{number: NewDecimal(src)}
		if buf, err = msgpack.Marshal(&tuple); err != nil {
			b.Fatal(err)
		}
		if err = msgpack.Unmarshal(buf, &v); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMPEncodeDecodeDecimal(b *testing.B) {
	for _, testcase := range benchmarkSamples {
		b.Run(testcase.numString, func(b *testing.B) {
			dec, err := decimal.NewFromString(testcase.numString)
			if err != nil {
				b.Fatal(err)
			}
			benchmarkMPEncodeDecode(b, dec)
		})
	}
}

func BenchmarkMPEncodeDecimal(b *testing.B) {
	for _, testcase := range benchmarkSamples {
		b.Run(testcase.numString, func(b *testing.B) {
			decNum, err := NewDecimalFromString(testcase.numString)
			if err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := msgpack.Marshal(decNum); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMPDecodeDecimal(b *testing.B) {
	for _, testcase := range benchmarkSamples {
		b.Run(testcase.numString, func(b *testing.B) {
			decNum, err := NewDecimalFromString(testcase.numString)
			if err != nil {
				b.Fatal(err)
			}
			buf, err := msgpack.Marshal(decNum)
			if err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := msgpack.Unmarshal(buf, &decNum); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func tupleValueIsDecimal(t *testing.T, tuples []any, number decimal.Decimal) {
	t.Helper()

	require.Len(t, tuples, 1, "Response Data len != 1")

	tpl, ok := tuples[0].([]any)
	require.True(t, ok, "Unexpected return value body")
	require.Len(t, tpl, 1, "Unexpected return value body (tuple len)")
	val, ok := tpl[0].(Decimal)
	require.True(t, ok, "Unexpected return value body (tuple 0 field)")
	require.True(t, val.Equal(number), "Unexpected return value body (tuple 0 field)")
}

func trimMPHeader(mpBuf []byte, fixExt bool) []byte {
	mpHeaderLen := 2
	if fixExt == false {
		mpHeaderLen = 3
	}
	return mpBuf[mpHeaderLen:]
}

func TestEncodeStringToBCD(t *testing.T) {
	samples := correctnessSamples
	samples = append(samples, rawSamples...)
	samples = append(samples, benchmarkSamples...)
	for _, testcase := range samples {
		t.Run(testcase.numString, func(t *testing.T) {
			buf, err := EncodeStringToBCD(testcase.numString)
			require.NoError(t, err, "Failed to msgpack.Encoder decimal '%s' to BCD", testcase.numString)
			b, _ := hex.DecodeString(testcase.mpBuf)
			bcdBuf := trimMPHeader(b, testcase.fixExt)
			require.Equal(t, bcdBuf, buf,
				"Failed to msgpack.Encoder decimal '%s' to BCD", testcase.numString)
		})
	}
}

func TestDecodeStringFromBCD(t *testing.T) {
	samples := correctnessSamples
	samples = append(samples, correctnessDecodeSamples...)
	samples = append(samples, rawSamples...)
	samples = append(samples, benchmarkSamples...)
	for _, testcase := range samples {
		t.Run(testcase.numString, func(t *testing.T) {
			b, _ := hex.DecodeString(testcase.mpBuf)
			bcdBuf := trimMPHeader(b, testcase.fixExt)
			s, exp, err := DecodeStringFromBCD(bcdBuf)
			require.NoError(t, err, "Failed to decode BCD '%x' to decimal", bcdBuf)

			decActual, err := decimal.NewFromString(s)
			require.NoError(t, err, "Failed to msgpack.Encoder string ('%s') to decimal", s)
			if exp != 0 {
				decActual = decActual.Shift(int32(exp))
			}
			decExpected, err := decimal.NewFromString(testcase.numString)
			require.NoError(t, err, "Failed to msgpack.Encoder string ('%s') to decimal", testcase.numString)
			require.True(t, decExpected.Equal(decActual),
				"Decoded decimal from BCD ('%x') is incorrect: expected '%s', actual '%s'",
				bcdBuf, testcase.numString, s)
		})
	}
}

func TestMPEncode(t *testing.T) {
	samples := correctnessSamples
	samples = append(samples, decimalSamples...)
	samples = append(samples, benchmarkSamples...)
	for _, testcase := range samples {
		t.Run(testcase.numString, func(t *testing.T) {
			dec, err := NewDecimalFromString(testcase.numString)
			require.NoError(t, err, "NewDecimalFromString() failed")
			buf, err := msgpack.Marshal(dec)
			require.NoError(t, err, "Marshalling failed")
			refBuf, _ := hex.DecodeString(testcase.mpBuf)
			require.Equal(t, refBuf, buf, "Failed to msgpack.Encoder decimal '%s'", testcase.numString)
		})
	}
}

func TestMPDecode(t *testing.T) {
	samples := correctnessSamples
	samples = append(samples, decimalSamples...)
	samples = append(samples, benchmarkSamples...)
	for _, testcase := range samples {
		t.Run(testcase.numString, func(t *testing.T) {
			mpBuf, err := hex.DecodeString(testcase.mpBuf)
			require.NoError(t, err, "hex.DecodeString() failed")
			var v any
			err = msgpack.Unmarshal(mpBuf, &v)
			require.NoError(t, err, "Unmsgpack.Marshalling failed")
			decActual, ok := v.(Decimal)
			require.True(t, ok, "Unable to convert to Decimal")

			decExpected, err := decimal.NewFromString(testcase.numString)
			require.NoError(t, err, "decimal.NewFromString() failed")
			require.True(t, decExpected.Equal(decActual.Decimal),
				"Decoded decimal ('%s') is incorrect", testcase.mpBuf)

			dec := msgpack.NewDecoder(iotest.OneByteReader(bytes.NewReader(mpBuf)))
			var streamed Decimal
			require.NoError(t, dec.Decode(&streamed))
			require.Equal(t, decActual, streamed)
		})
	}
}

func BenchmarkEncodeStringToBCD(b *testing.B) {
	for _, testcase := range benchmarkSamples {
		b.Run(testcase.numString, func(b *testing.B) {
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				_, err := EncodeStringToBCD(testcase.numString)
				assert.NoError(b, err)
			}
		})
	}
}

func BenchmarkDecodeStringFromBCD(b *testing.B) {
	for _, testcase := range benchmarkSamples {
		b.Run(testcase.numString, func(b *testing.B) {
			buf, _ := hex.DecodeString(testcase.mpBuf)
			bcdBuf := trimMPHeader(buf, testcase.fixExt)
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				_, _, err := DecodeStringFromBCD(bcdBuf)
				assert.NoError(b, err)
			}
		})
	}
}

func TestSelect(t *testing.T) {
	skipIfDecimalUnsupported(t)

	conn := test_helpers.ConnectWithValidation(t, dialer, opts)
	defer func() { _ = conn.Close() }()

	number, err := decimal.NewFromString("-12.34")
	require.NoError(t, err, "Failed to prepare test decimal")

	ins := NewInsertRequest(space).Tuple([]any{NewDecimal(number)})
	data, err := conn.Do(ins).Get()
	require.NoError(t, err, "Decimal insert failed")
	tupleValueIsDecimal(t, data, number)

	var offset uint32 = 0
	var limit uint32 = 1
	sel := NewSelectRequest(space).
		Index(index).
		Offset(offset).
		Limit(limit).
		Iterator(IterEq).
		Key([]any{NewDecimal(number)})
	data, err = conn.Do(sel).Get()
	require.NoError(t, err, "Decimal select failed")
	tupleValueIsDecimal(t, data, number)

	del := NewDeleteRequest(space).Index(index).Key([]any{NewDecimal(number)})
	data, err = conn.Do(del).Get()
	require.NoError(t, err, "Decimal delete failed")
	tupleValueIsDecimal(t, data, number)
}

func TestUnmarshal_from_decimal_new(t *testing.T) {
	skipIfDecimalUnsupported(t)

	conn := test_helpers.ConnectWithValidation(t, dialer, opts)
	defer func() { _ = conn.Close() }()

	samples := correctnessSamples
	samples = append(samples, correctnessDecodeSamples...)
	samples = append(samples, benchmarkSamples...)
	for _, testcase := range samples {
		str := testcase.numString
		t.Run(str, func(t *testing.T) {
			number, err := decimal.NewFromString(str)
			require.NoError(t, err, "Failed to prepare test decimal")

			call := NewEvalRequest("return require('decimal').new(...)").
				Args([]any{str})
			data, err := conn.Do(call).Get()
			require.NoError(t, err, "Decimal create failed")
			tupleValueIsDecimal(t, []any{data}, number)
		})
	}
}

func assertInsert(t *testing.T, conn *Connection, numString string) {
	t.Helper()

	number, err := decimal.NewFromString(numString)
	require.NoError(t, err, "Failed to prepare test decimal")

	ins := NewInsertRequest(space).Tuple([]any{NewDecimal(number)})
	data, err := conn.Do(ins).Get()
	require.NoError(t, err, "Decimal insert failed")
	tupleValueIsDecimal(t, data, number)

	del := NewDeleteRequest(space).Index(index).Key([]any{NewDecimal(number)})
	data, err = conn.Do(del).Get()
	require.NoError(t, err, "Decimal delete failed")
	tupleValueIsDecimal(t, data, number)
}

func TestInsert(t *testing.T) {
	skipIfDecimalUnsupported(t)

	conn := test_helpers.ConnectWithValidation(t, dialer, opts)
	defer func() { _ = conn.Close() }()

	samples := correctnessSamples
	samples = append(samples, benchmarkSamples...)
	for _, testcase := range samples {
		t.Run(testcase.numString, func(t *testing.T) {
			assertInsert(t, conn, testcase.numString)
		})
	}
}

func TestReplace(t *testing.T) {
	skipIfDecimalUnsupported(t)

	conn := test_helpers.ConnectWithValidation(t, dialer, opts)
	defer func() { _ = conn.Close() }()

	number, err := decimal.NewFromString("-12.34")
	require.NoError(t, err, "Failed to prepare test decimal")

	rep := NewReplaceRequest(space).Tuple([]any{NewDecimal(number)})
	dataRep, errRep := conn.Do(rep).Get()
	require.NoError(t, errRep, "Decimal replace failed")
	tupleValueIsDecimal(t, dataRep, number)

	sel := NewSelectRequest(space).
		Index(index).
		Limit(1).
		Iterator(IterEq).
		Key([]any{NewDecimal(number)})
	dataSel, errSel := conn.Do(sel).Get()
	require.NoError(t, errSel, "Decimal select failed")
	tupleValueIsDecimal(t, dataSel, number)
}

// runTestMain is a body of TestMain function
// (see https://pkg.go.dev/testing#hdr-Main).
// Using defer + os.Exit is not works so TestMain body
// is a separate function, see
// https://stackoverflow.com/questions/27629380/how-to-exit-a-go-program-honoring-deferred-calls
func runTestMain(m *testing.M) int {
	isLess, err := test_helpers.IsTarantoolVersionLess(2, 2, 0)
	if err != nil {
		log.Fatalf("Failed to extract Tarantool version: %s", err)
	}

	if isLess {
		log.Println("Skipping decimal tests...")
		isDecimalSupported = false
		return m.Run()
	} else {
		isDecimalSupported = true
	}

	instance, err := test_helpers.StartTarantool(test_helpers.StartOpts{
		Dialer:       dialer,
		InitScript:   "config.lua",
		Listen:       server,
		WaitStart:    100 * time.Millisecond,
		ConnectRetry: 10,
		RetryTimeout: 500 * time.Millisecond,
	})
	if err != nil {
		log.Printf("Failed to prepare test Tarantool: %s", err)
		return 1
	}
	defer test_helpers.StopTarantoolWithCleanup(instance)

	return m.Run()
}

func TestMain(m *testing.M) {
	code := runTestMain(m)
	os.Exit(code)
}

func TestDecimalString(t *testing.T) {
	tests := []struct {
		name             string
		input            string
		expected         string
		willUseOptimized bool
	}{
		{
			name:             "small positive decimal",
			input:            "123.45",
			expected:         "123.45",
			willUseOptimized: true,
		},
		{
			name:             "small negative decimal",
			input:            "-123.45",
			expected:         "-123.45",
			willUseOptimized: true,
		},
		{
			name:             "zero",
			input:            "0",
			expected:         "0",
			willUseOptimized: true,
		},
		{
			name:             "integer",
			input:            "12345",
			expected:         "12345",
			willUseOptimized: true,
		},
		{
			name:             "small decimal with leading zeros",
			input:            "0.00123",
			expected:         "0.00123",
			willUseOptimized: true,
		},
		{
			name:             "max int64",
			input:            "9223372036854775807",
			expected:         "9223372036854775807",
			willUseOptimized: true,
		},
		{
			name:             "min int64",
			input:            "-9223372036854775808",
			expected:         "-9223372036854775808",
			willUseOptimized: true,
		},
		{
			name:     "number beyond int64 range",
			input:    "9223372036854775808",
			expected: "9223372036854775808",
		},
		{
			name:             "very large decimal",
			input:            "123456789012345678901234567890.123456789",
			expected:         "123456789012345678901234567890.123456789",
			willUseOptimized: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dec, err := NewDecimalFromString(tt.input)
			require.NoError(t, err)

			result := dec.String()

			assert.Equal(t, tt.expected, result)

			assert.Equal(t, dec.Decimal.String(), result)
		})
	}
}

func TestTarantoolBCDCompatibility(t *testing.T) {
	testCases := []string{
		"123.45",
		"-123.45",
		"0.001",
		"100.00",
		"999999.999999",
	}

	for _, input := range testCases {
		t.Run(input, func(t *testing.T) {
			dec, err := NewDecimalFromString(input)
			require.NoError(t, err)

			msgpackData, err := dec.MarshalMsgpack()
			require.NoError(t, err)

			var dec2 Decimal
			err = dec2.UnmarshalMsgpack(msgpackData)
			require.NoError(t, err)

			originalStr := dec.String()
			roundtripStr := dec2.String()

			assert.Equal(t, originalStr, roundtripStr,
				"BCD roundtrip failed for input: %s", input)
		})
	}
}

func TestRealTarantoolUsage(t *testing.T) {
	operations := []struct {
		name string
		data map[string]any
	}{
		{
			name: "insert operation",
			data: map[string]any{
				"id":      1,
				"amount":  MustNewDecimal("123.45"),
				"balance": MustNewDecimal("-500.00"),
			},
		},
		{
			name: "update operation",
			data: map[string]any{
				"id":       2,
				"price":    MustNewDecimal("99.99"),
				"quantity": MustNewDecimal("1000.000"),
			},
		},
	}

	for _, op := range operations {
		t.Run(op.name, func(t *testing.T) {
			for key, value := range op.data {
				if dec, isDecimal := value.(Decimal); isDecimal {
					str := dec.String()

					if str == "" {
						t.Errorf("%s: string representation is empty", key)
					}

					validFirstChars := []string{
						".", "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "-",
					}
					firstChar := string(str[0])
					valid := slices.Contains(validFirstChars, firstChar)
					if !valid {
						t.Errorf("%s: string %q starts with invalid character %q",
							key, str, firstChar)
					}

					if dec.Decimal.String() != str {
						t.Errorf("%s: string representation mismatch:"+
							" Decimal.String()=%q, dec.String()=%q",
							key, dec.Decimal.String(), str)
					}
				}
			}
		})
	}
}

func Test100_00(t *testing.T) {
	dec := MustNewDecimal("100.00")

	coefficient := dec.Decimal.Coefficient()
	if !coefficient.IsInt64() {
		t.Errorf("Expected coefficient to be int64")
	}
	if coefficient.Int64() != 10000 {
		t.Errorf("Expected coefficient to be 10000, got %d", coefficient.Int64())
	}

	exponent := dec.Decimal.Exponent()
	if exponent != -2 {
		t.Errorf("Expected exponent to be -2, got %d", exponent)
	}

	result := dec.String()
	if result != "100" {
		t.Errorf(`Expected string "100", got %q`, result)
	}
}

func TestLargeNumberString(t *testing.T) {
	largeNumber := "123456789012345678901234567890.123456789"
	dec, err := NewDecimalFromString(largeNumber)
	if err != nil {
		t.Fatalf("Failed to create decimal: %v", err)
	}

	// Check that the coefficient does not fit in int64.
	coefficient := dec.Decimal.Coefficient()
	if coefficient.IsInt64() {
		t.Error("Expected coefficient to be too large for int64")
	}

	optimized := dec.String()
	standard := dec.Decimal.String()

	if optimized != standard {
		t.Errorf("Results differ: optimized=%s, standard=%s", optimized, standard)
	}

	if optimized != largeNumber {
		t.Errorf("Expected %s, got %s", largeNumber, optimized)
	}
}

func TestDecimalTrailingZeros(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"100.00", "100"},
		{"0.00", "0"},
		{"0.000", "0"},
		{"1.000", "1"},
		{"123.4500", "123.45"},
		{"0.00100", "0.001"},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			dec := MustNewDecimal(tt.input)
			result := dec.String()
			if result != tt.expected {
				t.Errorf("For %s: expected %s, got %s", tt.input, tt.expected, result)
			}
		})
	}
}

func TestDecimalStringPositiveExponent(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"1e2", "100"},
		{"1e3", "1000"},
		{"5e5", "500000"},
		{"-1e2", "-100"},
		{"-1e3", "-1000"},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			dec := MustNewDecimal(tt.input)
			result := dec.String()
			if result != tt.expected {
				t.Errorf("For %s: expected %s, got %s", tt.input, tt.expected, result)
			}
			// Verify it matches the standard implementation.
			if dec.Decimal.String() != result {
				t.Errorf("String mismatch: Decimal.String()=%s, dec.String()=%s",
					dec.Decimal.String(), result)
			}
		})
	}
}

func TestDecimalStringMinInt64WithScale(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		// Scale < length: -922337203685477580.8 has scale=1, length=18.
		{"scale_less_than_length", "-922337203685477580.8", "-922337203685477580.8"},
		// Scale == length: -0.9223372036854775808 has scale=19, length=19.
		{"scale_equals_length", "-0.9223372036854775808", "-0.9223372036854775808"},
		// Scale > length: -0.09223372036854775808 has scale=20, length=19.
		{"scale_greater_than_length", "-0.09223372036854775808", "-0.09223372036854775808"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dec := MustNewDecimal(tt.input)
			result := dec.String()
			if result != tt.expected {
				t.Errorf("For %s: expected %s, got %s", tt.input, tt.expected, result)
			}
			// Verify it matches the standard implementation.
			if dec.Decimal.String() != result {
				t.Errorf("String mismatch: Decimal.String()=%s, dec.String()=%s",
					dec.Decimal.String(), result)
			}
		})
	}
}

func TestDecimalStringNegativeTrailingZeros(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"-100.00", "-100"},
		{"-0.00", "0"},
		{"-1.000", "-1"},
		{"-123.4500", "-123.45"},
		{"-0.00100", "-0.001"},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			dec := MustNewDecimal(tt.input)
			result := dec.String()
			if result != tt.expected {
				t.Errorf("For %s: expected %s, got %s", tt.input, tt.expected, result)
			}
		})
	}
}

func TestDecimal_UnmarshalMsgpack_invalid(t *testing.T) {
	cases := map[string][]byte{
		"no data":           {},
		"no digits":         {0x00},
		"big scale":         {0xce, 0x7f, 0xff, 0xff, 0xff, 0x1c},
		"big negative":      {0xd2, 0x80, 0x00, 0x00, 0x00, 0x1c},
		"overflow of int32": {0xcf, 0, 0, 0, 1, 0, 0, 0, 0, 0x1c},
	}

	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			var dec Decimal
			require.Error(t, dec.UnmarshalMsgpack(data))
		})
	}
}

// A number takes several bytes, but up to a megabyte as a string. So values from a
// response must not be a part of an error.
func TestDecimal_responseErrorSize(t *testing.T) {
	number := []byte{0xc7, 0x06, 0x01, 0xce, 0x00, 0x0f, 0x42, 0x3f, 0x1c}
	resp, err := DecodeBaseResponse(Header{},
		bytes.NewReader(append([]byte{0x81, byte(iproto.IPROTO_DATA)}, number...)))
	require.NoError(t, err)

	_, err = resp.Decode()
	require.Error(t, err)
	require.Less(t, len(err.Error()), 100)
}

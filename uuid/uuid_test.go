package uuid_test

import (
	"bytes"
	"fmt"
	"log"
	"os"
	"reflect"
	"testing"
	"testing/iotest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"
	"github.com/vmihailenco/msgpack/v5"

	. "github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/test_helpers"
	_ "github.com/tarantool/go-tarantool/v3/uuid"
)

// There is no way to skip tests in testing.M,
// so we use this variable to pass info
// to each testing.T that it should skip.
var isUUIDSupported = false

var server = "127.0.0.1:3013"
var opts = Opts{
	Timeout: 5 * time.Second,
}
var dialer = NetDialer{
	Address:  server,
	User:     "test",
	Password: "test",
}

var space = "testUUID"
var index = "primary"

type TupleUUID struct {
	id uuid.UUID
}

func (t *TupleUUID) DecodeMsgpack(d *msgpack.Decoder) error {
	var err error
	var l int
	if l, err = d.DecodeArrayLen(); err != nil {
		return err
	}
	if l != 1 {
		return fmt.Errorf("array len doesn't match: %d", l)
	}
	res, err := d.DecodeInterface()
	if err != nil {
		return err
	}
	t.id = res.(uuid.UUID)
	return nil
}

func tupleValueIsId(t *testing.T, tuples []any, id uuid.UUID) {
	t.Helper()

	require.Len(t, tuples, 1, "Response Data len != 1")

	tpl, ok := tuples[0].([]any)
	require.True(t, ok, "Unexpected return value body")
	require.Len(t, tpl, 1, "Unexpected return value body (tuple len)")
	val, ok := tpl[0].(uuid.UUID)
	require.True(t, ok, "Unexpected return value body (tuple 0 field)")
	assert.Equal(t, id, val, "Unexpected return value body (tuple 0 field)")
}

func TestSelect(t *testing.T) {
	if isUUIDSupported == false {
		t.Skip("Skipping test for Tarantool without UUID support in msgpack")
	}

	conn := test_helpers.ConnectWithValidation(t, dialer, opts)
	defer func() { _ = conn.Close() }()

	id, uuidErr := uuid.Parse("c8f0fa1f-da29-438c-a040-393f1126ad39")
	require.NoError(t, uuidErr, "Failed to prepare test uuid")

	sel := NewSelectRequest(space).
		Index(index).
		Limit(1).
		Iterator(IterEq).
		Key([]any{id})
	data, errSel := conn.Do(sel).Get()
	require.NoError(t, errSel, "UUID select failed")
	tupleValueIsId(t, data, id)

	var tuples []TupleUUID
	errTyp := conn.Do(sel).GetTyped(&tuples)
	require.NoError(t, errTyp, "Failed to SelectTyped")
	require.Len(t, tuples, 1, "Result len of SelectTyped != 1")
	assert.Equal(t, id, tuples[0].id, "Bad value loaded from SelectTyped")
}

func TestReplace(t *testing.T) {
	if isUUIDSupported == false {
		t.Skip("Skipping test for Tarantool without UUID support in msgpack")
	}

	conn := test_helpers.ConnectWithValidation(t, dialer, opts)
	defer func() { _ = conn.Close() }()

	id, uuidErr := uuid.Parse("64d22e4d-ac92-4a23-899a-e59f34af5479")
	require.NoError(t, uuidErr, "Failed to prepare test uuid")

	rep := NewReplaceRequest(space).Tuple([]any{id})
	dataRep, errRep := conn.Do(rep).Get()
	require.NoError(t, errRep, "UUID replace failed")
	tupleValueIsId(t, dataRep, id)

	sel := NewSelectRequest(space).
		Index(index).
		Limit(1).
		Iterator(IterEq).
		Key([]any{id})
	dataSel, errSel := conn.Do(sel).Get()
	require.NoError(t, errSel, "UUID select failed")
	tupleValueIsId(t, dataSel, id)
}

// runTestMain is a body of TestMain function
// (see https://pkg.go.dev/testing#hdr-Main).
// Using defer + os.Exit is not works so TestMain body
// is a separate function, see
// https://stackoverflow.com/questions/27629380/how-to-exit-a-go-program-honoring-deferred-calls
func runTestMain(m *testing.M) int {
	isLess, err := test_helpers.IsTarantoolVersionLess(2, 4, 1)
	if err != nil {
		log.Fatalf("Failed to extract tarantool version: %s", err)
	}

	if isLess {
		log.Println("Skipping UUID tests...")
		isUUIDSupported = false
		return m.Run()
	} else {
		isUUIDSupported = true
	}

	inst, err := test_helpers.StartTarantool(test_helpers.StartOpts{
		Dialer:       dialer,
		InitScript:   "config.lua",
		Listen:       server,
		WaitStart:    100 * time.Millisecond,
		ConnectRetry: 10,
		RetryTimeout: 500 * time.Millisecond,
	})
	if err != nil {
		log.Printf("Failed to prepare test tarantool: %s", err)
		return 1
	}
	defer test_helpers.StopTarantoolWithCleanup(inst)

	return m.Run()
}

func TestMain(m *testing.M) {
	code := runTestMain(m)
	os.Exit(code)
}

func TestUUID_shortReads(t *testing.T) {
	want := uuid.MustParse("c8f0fa1f-da29-438c-a040-393f1126ad39")
	data, err := msgpack.Marshal(want)
	require.NoError(t, err)

	var got uuid.UUID
	dec := msgpack.NewDecoder(iotest.OneByteReader(bytes.NewReader(data)))
	require.NoError(t, dec.Decode(&got))
	require.Equal(t, want, got)
}

// A UUID with a wrong size must not affect decoding of the values that follow.
func TestUUID_invalidLength(t *testing.T) {
	for _, data := range [][]byte{
		append([]byte{0xd4, 0x02}, make([]byte, 17)...),
		append([]byte{0xc7, 0x11, 0x02}, make([]byte, 17)...),
	} {
		var id uuid.UUID
		require.ErrorContains(t, msgpack.Unmarshal(data, &id), "invalid uuid length")
	}
}

func TestUUID_nilInResponse(t *testing.T) {
	body := []byte{0x81, byte(iproto.IPROTO_DATA), 0x91, 0xc0}
	resp, err := DecodeBaseResponse(Header{}, bytes.NewReader(body))
	require.NoError(t, err)

	var ids []uuid.UUID
	require.ErrorContains(t, resp.DecodeTyped(&ids), "unexpected MessagePack value")
}

// A decoder of a user's extension type may use the library too.
func TestUUID_nilInUserExt(t *testing.T) {
	const extID = 70

	type user struct{ ID uuid.UUID }

	msgpack.RegisterExtDecoder(extID, user{},
		func(d *msgpack.Decoder, v reflect.Value, _ int) error {
			var fields map[string]uuid.UUID
			err := d.Decode(&fields)
			v.Set(reflect.ValueOf(user{fields["ID"]}))
			return err
		})
	defer msgpack.UnregisterExt(extID)

	body := []byte{0x81, byte(iproto.IPROTO_DATA), 0x91, 0xc7, 0x05, extID,
		0x81, 0xa2, 'I', 'D', 0xc0}
	resp, err := DecodeBaseResponse(Header{}, bytes.NewReader(body))
	require.NoError(t, err)

	_, err = resp.Decode()
	require.ErrorContains(t, err, "unexpected MessagePack value")
}

// A payload of a user's extension type has a UUID that looks like a map and a huge
// array after it. The array must not be available for a decoder.
func TestUUID_hugeArrayInUserExt(t *testing.T) {
	const extID = 71

	type user struct{ value any }

	msgpack.RegisterExtDecoder(extID, user{},
		func(d *msgpack.Decoder, v reflect.Value, _ int) error {
			value, err := d.DecodeInterface()
			v.Set(reflect.ValueOf(user{value}))
			return err
		})
	defer msgpack.UnregisterExt(extID)

	payload := append([]byte{0x92, 0xd8, 0x02, 0xdf, 0xff, 0xff, 0xff, 0xff},
		make([]byte, 11)...)
	payload = append(payload, 0xdd, 0xff, 0xff, 0xff, 0xff)
	body := append([]byte{0x81, byte(iproto.IPROTO_DATA), 0x91,
		0xc7, byte(len(payload)), extID}, payload...)
	resp, err := DecodeBaseResponse(Header{}, bytes.NewReader(body))
	require.NoError(t, err)

	_, err = resp.Decode()
	require.Error(t, err)
}

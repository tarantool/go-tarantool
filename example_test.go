package tarantool_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"time"

	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/test_helpers"
)

type Tuple struct {
	// Instruct msgpack to pack this struct as array, so no custom packer
	// is needed.
	_msgpack struct{} `msgpack:",asArray"` //nolint:unused
	Id       uint
	Msg      string
	Name     string
}

func exampleConnect(dialer tarantool.Dialer, opts tarantool.Opts) *tarantool.Connection {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	conn, err := tarantool.Connect(ctx, dialer, opts)
	if err != nil {
		panic("Connection is not established: " + err.Error())
	}
	return conn
}

func ExampleIntKey() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	const space = "test"
	const index = "primary"
	tuple := []any{int(1111), "hello", "world"}
	_, err := conn.Do(tarantool.NewReplaceRequest(space).Tuple(tuple)).Get()
	fmt.Println("Error", err)

	var t []Tuple
	err = conn.Do(tarantool.NewSelectRequest(space).
		Index(index).
		Iterator(tarantool.IterEq).
		Key(tarantool.IntKey{1111}),
	).GetTyped(&t)
	fmt.Println("Error", err)
	fmt.Println("Data", t)
	// Output:
	// Error <nil>
	// Error <nil>
	// Data [{{} 1111 hello world}]
}

func ExampleUintKey() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	const space = "test"
	const index = "primary"
	tuple := []any{uint(1111), "hello", "world"}
	_, err := conn.Do(tarantool.NewReplaceRequest(space).Tuple(tuple)).Get()
	fmt.Println("Error", err)

	var t []Tuple
	err = conn.Do(tarantool.NewSelectRequest(space).
		Index(index).
		Iterator(tarantool.IterEq).
		Key(tarantool.UintKey{1111}),
	).GetTyped(&t)
	fmt.Println("Error", err)
	fmt.Println("Data", t)
	// Output:
	// Error <nil>
	// Error <nil>
	// Data [{{} 1111 hello world}]
}

func ExampleStringKey() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	const space = "teststring"
	const index = "primary"
	tuple := []any{"any", []byte{0x01, 0x02}}
	_, err := conn.Do(tarantool.NewReplaceRequest(space).Tuple(tuple)).Get()
	fmt.Println("Error", err)

	t := []struct {
		Key   string
		Value []byte
	}{}
	err = conn.Do(tarantool.NewSelectRequest(space).
		Index(index).
		Iterator(tarantool.IterEq).
		Key(tarantool.StringKey{"any"}),
	).GetTyped(&t)
	fmt.Println("Error", err)
	fmt.Println("Data", t)
	// Output:
	// Error <nil>
	// Error <nil>
	// Data [{any [1 2]}]
}

func ExampleIntIntKey() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	const space = "testintint"
	const index = "primary"
	tuple := []any{1, 2, "foo"}
	_, err := conn.Do(tarantool.NewReplaceRequest(space).Tuple(tuple)).Get()
	fmt.Println("Error", err)

	t := []struct {
		Key1  int
		Key2  int
		Value string
	}{}
	err = conn.Do(tarantool.NewSelectRequest(space).
		Index(index).
		Iterator(tarantool.IterEq).
		Key(tarantool.IntIntKey{1, 2}),
	).GetTyped(&t)
	fmt.Println("Error", err)
	fmt.Println("Data", t)
	// Output:
	// Error <nil>
	// Error <nil>
	// Data [{1 2 foo}]
}

func ExamplePingRequest() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	// Ping a Tarantool instance to check connection.
	data, err := conn.Do(tarantool.NewPingRequest()).Get()
	fmt.Println("Ping Data", data)
	fmt.Println("Ping Error", err)
	// Output:
	// Ping Data []
	// Ping Error <nil>
}

// To pass contexts to request objects, use the Context() method.
// Pay attention that when using context with request objects,
// the timeout option for Connection will not affect the lifetime
// of the request. For those purposes use context.WithTimeout() as
// the root context.
func ExamplePingRequest_Context() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	timeout := time.Nanosecond

	// This way you may set the a common timeout for requests with a context.
	rootCtx, cancelRoot := context.WithTimeout(context.Background(), timeout)
	defer cancelRoot()

	// This context will be canceled with the root after commonTimeout.
	ctx, cancel := context.WithCancel(rootCtx)
	defer cancel()

	req := tarantool.NewPingRequest().Context(ctx)

	// Ping a Tarantool instance to check connection.
	data, err := conn.Do(req).Get()
	fmt.Println("Ping Resp data", data)
	fmt.Println("Ping Error", regexp.MustCompile("[0-9]+").ReplaceAllString(err.Error(), "N"))
	// Output:
	// Ping Resp data []
	// Ping Error context is done (request ID N): context deadline exceeded
}

func ExampleSelectRequest() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	for i := 1111; i <= 1112; i++ {
		_, err := conn.Do(tarantool.NewReplaceRequest(spaceNo).
			Tuple([]any{uint(i), "hello", "world"}),
		).Get()
		fmt.Println("Error", err)
	}

	key := []any{uint(1111)}
	resp, err := conn.Do(tarantool.NewSelectRequest(617).
		Limit(100).
		Iterator(tarantool.IterEq).
		Key(key),
	).GetResponse()

	if err != nil {
		fmt.Printf("error in select is %v", err)
		return
	}
	selResp, ok := resp.(*tarantool.SelectResponse)
	if !ok {
		fmt.Print("wrong response type")
		return
	}

	pos, err := selResp.Pos()
	if err != nil {
		fmt.Printf("error in Pos: %v", err)
		return
	}
	fmt.Printf("pos for Select is %v\n", pos)

	data, err := resp.Decode()
	if err != nil {
		fmt.Printf("error while decoding: %v", err)
		return
	}
	fmt.Printf("response is %#v\n", data)

	var res []Tuple
	err = conn.Do(tarantool.NewSelectRequest("test").
		Index("primary").
		Limit(100).
		Iterator(tarantool.IterEq).
		Key(key),
	).GetTyped(&res)
	if err != nil {
		fmt.Printf("error in select is %v", err)
		return
	}
	fmt.Printf("response is %v\n", res)

	// Output:
	// Error <nil>
	// Error <nil>
	// pos for Select is []
	// response is []interface {}{[]interface {}{0x457, "hello", "world"}}
	// response is [{{} 1111 hello world}]
}

func ExampleSelectRequest_spaceAndIndexNames() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	req := tarantool.NewSelectRequest(spaceName).Index(indexName)
	data, err := conn.Do(req).Get()

	if err != nil {
		fmt.Printf("Failed to execute the request: %s\n", err)
	} else {
		fmt.Println(data)
	}
}

// To get formats of tuples, require the protocol feature in a dialer and use
// FormattedTuple as a target type.
func ExampleFormattedTuple() {
	// Tarantool supports formats of tuples in responses since version 3.0.0.
	isLess, err := test_helpers.IsTarantoolVersionLess(3, 0, 0)
	if err != nil || isLess {
		return
	}

	formatDialer := dialer
	formatDialer.RequiredProtocolInfo = tarantool.ProtocolInfo{
		Features: []iproto.Feature{iproto.IPROTO_FEATURE_DML_TUPLE_EXTENSION},
	}
	conn := exampleConnect(formatDialer, opts)
	defer func() { _ = conn.Close() }()

	key := []any{uint(11)}
	defer func() {
		_, _ = conn.Do(tarantool.NewDeleteRequest("schematest").Key(key)).Get()
	}()

	var tuples []tarantool.FormattedTuple
	err = conn.Do(tarantool.NewReplaceRequest("schematest").
		Tuple([]any{uint(11), 1, "hello", 3, 4, "world", nil, nil}),
	).GetTyped(&tuples)
	if err != nil {
		fmt.Printf("Failed to execute the request: %s\n", err)
		return
	}
	for _, tuple := range tuples {
		value, ok := tuple.Get("name2")
		fmt.Println(tuple.Format[2].Name, tuple.Format[2].Type, value, ok)
	}
}

// To get formats of tuples from a function, require the protocol feature in
// a dialer and use FormattedTuple as a target type.
func ExampleFormattedTuple_call() {
	// Tarantool supports formats of tuples since version 3.0.0.
	isLess, err := test_helpers.IsTarantoolVersionLess(3, 0, 0)
	if err != nil || isLess {
		return
	}

	formatDialer := dialer
	formatDialer.RequiredProtocolInfo = tarantool.ProtocolInfo{
		Features: []iproto.Feature{iproto.IPROTO_FEATURE_CALL_RET_TUPLE_EXTENSION},
	}
	conn := exampleConnect(formatDialer, opts)
	defer func() { _ = conn.Close() }()

	// The function receives box.tuple objects and returns them.
	user := tarantool.FormattedTuple{
		Fields: []any{1, "Alice"},
		Format: tarantool.TupleFormat{
			{Name: "id", Type: "unsigned"},
			{Name: "name", Type: "string"},
		},
	}
	req := tarantool.NewEvalRequest("local user = ... return user.name, {user = user}").
		Args([]any{user})

	var result struct {
		_msgpack struct{} `msgpack:",as_array"`
		Name     string
		Data     struct {
			User tarantool.FormattedTuple `msgpack:"user"`
		}
	}
	if err := conn.Do(req).GetTyped(&result); err != nil {
		fmt.Printf("Failed to execute the request: %s\n", err)
		return
	}
	fmt.Println(result.Name, result.Data.User.Map())
}

func ExampleInsertRequest() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	// Insert a new tuple { 31, 1 }.
	data, err := conn.Do(tarantool.NewInsertRequest(spaceNo).
		Tuple([]any{uint(31), "test", "one"}),
	).Get()
	fmt.Println("Insert 31")
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	// Insert a new tuple { 32, 1 }.
	data, err = conn.Do(tarantool.NewInsertRequest("test").
		Tuple(&Tuple{Id: 32, Msg: "test", Name: "one"}),
	).Get()
	fmt.Println("Insert 32")
	fmt.Println("Error", err)
	fmt.Println("Data", data)

	// Delete tuple with primary key { 31 }.
	_, err = conn.Do(tarantool.NewDeleteRequest("test").
		Index("primary").
		Key([]any{uint(31)}),
	).Get()
	fmt.Println("Error", err)
	// Delete tuple with primary key { 32 }.
	_, err = conn.Do(tarantool.NewDeleteRequest("test").
		Index(indexNo).
		Key([]any{uint(31)}),
	).Get()
	fmt.Println("Error", err)
	// Output:
	// Insert 31
	// Error <nil>
	// Data [[31 test one]]
	// Insert 32
	// Error <nil>
	// Data [[32 test one]]
	// Error <nil>
	// Error <nil>
}

func ExampleInsertRequest_spaceAndIndexNames() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	req := tarantool.NewInsertRequest(spaceName)
	data, err := conn.Do(req).Get()

	if err != nil {
		fmt.Printf("Failed to execute the request: %s\n", err)
	} else {
		fmt.Println(data)
	}
}

func ExampleDeleteRequest() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	// Insert a new tuple { 35, 1 }.
	_, err := conn.Do(tarantool.NewInsertRequest(spaceNo).
		Tuple([]any{uint(35), "test", "one"}),
	).Get()
	fmt.Println("Error", err)
	// Insert a new tuple { 36, 1 }.
	_, err = conn.Do(tarantool.NewInsertRequest("test").
		Tuple(&Tuple{Id: 36, Msg: "test", Name: "one"}),
	).Get()
	fmt.Println("Error", err)

	// Delete tuple with primary key { 35 }.
	data, err := conn.Do(tarantool.NewDeleteRequest(spaceNo).
		Index(indexNo).
		Key([]any{uint(35)}),
	).Get()
	fmt.Println("Delete 35")
	fmt.Println("Error", err)
	fmt.Println("Data", data)

	// Delete tuple with primary key { 36 }.
	data, err = conn.Do(tarantool.NewDeleteRequest("test").
		Index("primary").
		Key([]any{uint(36)}),
	).Get()
	fmt.Println("Delete 36")
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	// Output:
	// Error <nil>
	// Error <nil>
	// Delete 35
	// Error <nil>
	// Data [[35 test one]]
	// Delete 36
	// Error <nil>
	// Data [[36 test one]]
}

func ExampleDeleteRequest_spaceAndIndexNames() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	req := tarantool.NewDeleteRequest(spaceName).Index(indexName)
	data, err := conn.Do(req).Get()

	if err != nil {
		fmt.Printf("Failed to execute the request: %s\n", err)
	} else {
		fmt.Println(data)
	}
}

func ExampleReplaceRequest() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	// Insert a new tuple { 13, 1 }.
	_, _ = conn.Do(tarantool.NewInsertRequest(spaceNo).
		Tuple([]any{uint(13), "test", "one"}),
	).Get()

	// Replace a tuple with primary key 13.
	// Note, Tuple is defined within tests, and has EncdodeMsgpack and
	// DecodeMsgpack methods.
	data, err := conn.Do(tarantool.NewReplaceRequest(spaceNo).
		Tuple([]any{uint(13), 1}),
	).Get()
	fmt.Println("Replace 13")
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	data, err = conn.Do(tarantool.NewReplaceRequest("test").
		Tuple([]any{uint(13), 1}),
	).Get()
	fmt.Println("Replace 13")
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	data, err = conn.Do(tarantool.NewReplaceRequest("test").
		Tuple(&Tuple{Id: 13, Msg: "test", Name: "eleven"}),
	).Get()
	fmt.Println("Replace 13")
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	data, err = conn.Do(tarantool.NewReplaceRequest("test").
		Tuple(&Tuple{Id: 13, Msg: "test", Name: "twelve"}),
	).Get()
	fmt.Println("Replace 13")
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	// Output:
	// Replace 13
	// Error <nil>
	// Data [[13 1]]
	// Replace 13
	// Error <nil>
	// Data [[13 1]]
	// Replace 13
	// Error <nil>
	// Data [[13 test eleven]]
	// Replace 13
	// Error <nil>
	// Data [[13 test twelve]]
}

func ExampleReplaceRequest_spaceAndIndexNames() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	req := tarantool.NewReplaceRequest(spaceName)
	data, err := conn.Do(req).Get()

	if err != nil {
		fmt.Printf("Failed to execute the request: %s\n", err)
	} else {
		fmt.Println(data)
	}
}

func ExampleUpdateRequest() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	for i := 1111; i <= 1112; i++ {
		_, err := conn.Do(tarantool.NewReplaceRequest(spaceNo).
			Tuple([]any{uint(i), "text", 1, 1, 1, 1, 1}),
		).Get()
		fmt.Println("Error", err)
	}

	req := tarantool.NewUpdateRequest(617).
		Key(tarantool.IntKey{1111}).
		Operations(tarantool.NewOperations().
			Add(2, 1).
			Subtract(3, 1).
			BitwiseAnd(4, 1).
			BitwiseOr(5, 1).
			BitwiseXor(6, 1).
			Splice(1, 1, 2, "!!").
			Insert(7, "new").
			Assign(7, "updated"))
	data, err := conn.Do(req).Get()
	if err != nil {
		fmt.Printf("error in do update request is %v", err)
		return
	}
	fmt.Printf("response is %#v\n", data)
	// Output:
	// Error <nil>
	// Error <nil>
	// response is []interface {}{[]interface {}{0x457, "t!!t", 2, 0, 1, 1, 0, "updated"}}
}

func ExampleUpdateRequest_spaceAndIndexNames() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	req := tarantool.NewUpdateRequest(spaceName).Index(indexName)
	data, err := conn.Do(req).Get()

	if err != nil {
		fmt.Printf("Failed to execute the request: %s\n", err)
	} else {
		fmt.Println(data)
	}
}

func ExampleUpsertRequest() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	var req tarantool.Request
	req = tarantool.NewUpsertRequest(617).
		Tuple([]any{uint(1113), "first", "first"}).
		Operations(tarantool.NewOperations().Assign(1, "updated"))
	data, err := conn.Do(req).Get()
	if err != nil {
		fmt.Printf("error in do select upsert is %v", err)
		return
	}
	fmt.Printf("response is %#v\n", data)

	req = tarantool.NewUpsertRequest("test").
		Tuple([]any{uint(1113), "second", "second"}).
		Operations(tarantool.NewOperations().Assign(2, "updated"))
	fut := conn.Do(req)
	data, err = fut.Get()
	if err != nil {
		fmt.Printf("error in do async upsert request is %v", err)
		return
	}
	fmt.Printf("response is %#v\n", data)

	req = tarantool.NewSelectRequest(617).
		Limit(100).
		Key(tarantool.IntKey{1113})
	data, err = conn.Do(req).Get()
	if err != nil {
		fmt.Printf("error in do select request is %v", err)
		return
	}
	fmt.Printf("response is %#v\n", data)
	// Output:
	// response is []interface {}{}
	// response is []interface {}{}
	// response is []interface {}{[]interface {}{0x459, "first", "updated"}}
}

func ExampleUpsertRequest_spaceAndIndexNames() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	req := tarantool.NewUpsertRequest(spaceName)
	data, err := conn.Do(req).Get()

	if err != nil {
		fmt.Printf("Failed to execute the request: %s\n", err)
	} else {
		fmt.Println(data)
	}
}

func ExampleCallRequest() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	// Call a function 'simple_concat' with arguments.
	data, err := conn.Do(tarantool.NewCallRequest("simple_concat").
		Args([]any{"1"}),
	).Get()
	fmt.Println("Call simple_concat()")
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	// Output:
	// Call simple_concat()
	// Error <nil>
	// Data [11]
}

func ExampleEvalRequest() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	// Run raw Lua code.
	data, err := conn.Do(tarantool.NewEvalRequest("return 1 + 2")).Get()
	fmt.Println("Eval 'return 1 + 2'")
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	// Output:
	// Eval 'return 1 + 2'
	// Error <nil>
	// Data [3]
}

// To use SQL to query a tarantool instance, use ExecuteRequest.
//
// Pay attention that with different types of queries (DDL, DQL, DML etc.)
// some fields of the response structure (MetaData and InfoAutoincrementIds
// in SQLInfo) may be nil.
func ExampleExecuteRequest() {
	// Tarantool supports SQL since version 2.0.0
	isLess, _ := test_helpers.IsTarantoolVersionLess(2, 0, 0)
	if isLess {
		return
	}

	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	req := tarantool.NewExecuteRequest(
		"CREATE TABLE SQL_TEST (id INTEGER PRIMARY KEY, name STRING)")
	resp, err := conn.Do(req).GetResponse()
	fmt.Println("Execute")
	fmt.Println("Error", err)

	data, err := resp.Decode()
	fmt.Println("Error", err)
	fmt.Println("Data", data)

	exResp, ok := resp.(*tarantool.ExecuteResponse)
	if !ok {
		fmt.Printf("wrong response type")
		return
	}

	metaData, err := exResp.MetaData()
	fmt.Println("MetaData", metaData)
	fmt.Println("Error", err)

	sqlInfo, err := exResp.SQLInfo()
	fmt.Println("SQL Info", sqlInfo)
	fmt.Println("Error", err)

	// There are 4 options to pass named parameters to an SQL query:
	// 1) The simple map;
	sqlBind1 := map[string]any{
		"id":   1,
		"name": "test",
	}

	// 2) Any type of structure;
	sqlBind2 := struct {
		Id   int
		Name string
	}{1, "test"}

	// 3) It is possible to use []tarantool.KeyValueBind;
	sqlBind3 := []any{
		tarantool.KeyValueBind{Key: "id", Value: 1},
		tarantool.KeyValueBind{Key: "name", Value: "test"},
	}

	// 4) []interface{} slice with tarantool.KeyValueBind items inside;
	sqlBind4 := []tarantool.KeyValueBind{
		{"id", 1},
		{"name", "test"},
	}

	// 1)
	req = tarantool.NewExecuteRequest(
		"CREATE TABLE SQL_TEST (id INTEGER PRIMARY KEY, name STRING)")
	req = req.Args(sqlBind1)
	resp, err = conn.Do(req).GetResponse()
	fmt.Println("Execute")
	fmt.Println("Error", err)
	data, err = resp.Decode()
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	exResp, ok = resp.(*tarantool.ExecuteResponse)
	if !ok {
		fmt.Printf("wrong response type")
		return
	}
	metaData, err = exResp.MetaData()
	fmt.Println("MetaData", metaData)
	fmt.Println("Error", err)
	sqlInfo, err = exResp.SQLInfo()
	fmt.Println("SQL Info", sqlInfo)
	fmt.Println("Error", err)

	// 2)
	req = req.Args(sqlBind2)
	resp, err = conn.Do(req).GetResponse()
	fmt.Println("Execute")
	fmt.Println("Error", err)
	data, err = resp.Decode()
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	exResp, ok = resp.(*tarantool.ExecuteResponse)
	if !ok {
		fmt.Printf("wrong response type")
		return
	}
	metaData, err = exResp.MetaData()
	fmt.Println("MetaData", metaData)
	fmt.Println("Error", err)
	sqlInfo, err = exResp.SQLInfo()
	fmt.Println("SQL Info", sqlInfo)
	fmt.Println("Error", err)

	// 3)
	req = req.Args(sqlBind3)
	resp, err = conn.Do(req).GetResponse()
	fmt.Println("Execute")
	fmt.Println("Error", err)
	data, err = resp.Decode()
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	exResp, ok = resp.(*tarantool.ExecuteResponse)
	if !ok {
		fmt.Printf("wrong response type")
		return
	}
	metaData, err = exResp.MetaData()
	fmt.Println("MetaData", metaData)
	fmt.Println("Error", err)
	sqlInfo, err = exResp.SQLInfo()
	fmt.Println("SQL Info", sqlInfo)
	fmt.Println("Error", err)

	// 4)
	req = req.Args(sqlBind4)
	resp, err = conn.Do(req).GetResponse()
	fmt.Println("Execute")
	fmt.Println("Error", err)
	data, err = resp.Decode()
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	exResp, ok = resp.(*tarantool.ExecuteResponse)
	if !ok {
		fmt.Printf("wrong response type")
		return
	}
	metaData, err = exResp.MetaData()
	fmt.Println("MetaData", metaData)
	fmt.Println("Error", err)
	sqlInfo, err = exResp.SQLInfo()
	fmt.Println("SQL Info", sqlInfo)
	fmt.Println("Error", err)

	// The way to pass positional arguments to an SQL query.
	req = tarantool.NewExecuteRequest(
		"SELECT id FROM SQL_TEST WHERE id=? AND name=?").
		Args([]any{2, "test"})
	resp, err = conn.Do(req).GetResponse()
	fmt.Println("Execute")
	fmt.Println("Error", err)
	data, err = resp.Decode()
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	exResp, ok = resp.(*tarantool.ExecuteResponse)
	if !ok {
		fmt.Printf("wrong response type")
		return
	}
	metaData, err = exResp.MetaData()
	fmt.Println("MetaData", metaData)
	fmt.Println("Error", err)
	sqlInfo, err = exResp.SQLInfo()
	fmt.Println("SQL Info", sqlInfo)
	fmt.Println("Error", err)

	// The way to pass SQL expression with using custom packing/unpacking for
	// a type.
	var res []Tuple
	req = tarantool.NewExecuteRequest(
		"SELECT id, name, name FROM SQL_TEST WHERE id=?").
		Args([]any{2})
	err = conn.Do(req).GetTyped(&res)
	fmt.Println("ExecuteTyped")
	fmt.Println("Error", err)
	fmt.Println("Data", res)

	// For using different types of parameters (positioned/named), collect all
	// items in []interface{}.
	// All "named" items must be passed with tarantool.KeyValueBind{}.
	req = tarantool.NewExecuteRequest(
		"SELECT id FROM SQL_TEST WHERE id=? AND name=?").
		Args([]any{tarantool.KeyValueBind{"id", 1}, "test"})
	resp, err = conn.Do(req).GetResponse()
	fmt.Println("Execute")
	fmt.Println("Error", err)
	data, err = resp.Decode()
	fmt.Println("Error", err)
	fmt.Println("Data", data)
	exResp, ok = resp.(*tarantool.ExecuteResponse)
	if !ok {
		fmt.Printf("wrong response type")
		return
	}
	metaData, err = exResp.MetaData()
	fmt.Println("MetaData", metaData)
	fmt.Println("Error", err)
	sqlInfo, err = exResp.SQLInfo()
	fmt.Println("SQL Info", sqlInfo)
	fmt.Println("Error", err)
}

func getTestTxnDialer() tarantool.Dialer {
	txnDialer := dialer

	// Assert that server supports expected protocol features.
	txnDialer.RequiredProtocolInfo = tarantool.ProtocolInfo{
		Version: tarantool.ProtocolVersion(1),
		Features: []iproto.Feature{
			iproto.IPROTO_FEATURE_STREAMS,
			iproto.IPROTO_FEATURE_TRANSACTIONS,
		},
	}

	return txnDialer
}

func ExampleCommitRequest() {
	var req tarantool.Request
	var err error

	// Tarantool supports streams and interactive transactions since version 2.10.0
	isLess, _ := test_helpers.IsTarantoolVersionLess(2, 10, 0)
	if err != nil || isLess {
		return
	}

	txnDialer := getTestTxnDialer()
	conn := exampleConnect(txnDialer, opts)
	defer func() { _ = conn.Close() }()

	stream, _ := conn.NewStream()

	// Begin transaction
	req = tarantool.NewBeginRequest()
	data, err := stream.Do(req).Get()
	if err != nil {
		fmt.Printf("Failed to Begin: %s", err.Error())
		return
	}
	fmt.Printf("Begin transaction: response is %#v\n", data)

	// Insert in stream
	req = tarantool.NewInsertRequest(spaceName).
		Tuple([]any{uint(1001), "commit_hello", "commit_world"})
	data, err = stream.Do(req).Get()
	if err != nil {
		fmt.Printf("Failed to Insert: %s", err.Error())
		return
	}
	fmt.Printf("Insert in stream: response is %#v\n", data)

	// Select not related to the transaction
	// while transaction is not committed
	// result of select is empty
	selectReq := tarantool.NewSelectRequest(spaceNo).
		Index(indexNo).
		Limit(1).
		Iterator(tarantool.IterEq).
		Key([]any{uint(1001)})
	data, err = conn.Do(selectReq).Get()
	if err != nil {
		fmt.Printf("Failed to Select: %s", err.Error())
		return
	}
	fmt.Printf("Select out of stream before commit: response is %#v\n", data)

	// Select in stream
	data, err = stream.Do(selectReq).Get()
	if err != nil {
		fmt.Printf("Failed to Select: %s", err.Error())
		return
	}
	fmt.Printf("Select in stream: response is %#v\n", data)

	// Commit transaction
	req = tarantool.NewCommitRequest()
	data, err = stream.Do(req).Get()
	if err != nil {
		fmt.Printf("Failed to Commit: %s", err.Error())
		return
	}
	fmt.Printf("Commit transaction: response is %#v\n", data)

	// Select outside of transaction
	data, err = conn.Do(selectReq).Get()
	if err != nil {
		fmt.Printf("Failed to Select: %s", err.Error())
		return
	}
	fmt.Printf("Select after commit: response is %#v\n", data)
}

func ExampleRollbackRequest() {
	var req tarantool.Request
	var err error

	// Tarantool supports streams and interactive transactions since version 2.10.0
	isLess, _ := test_helpers.IsTarantoolVersionLess(2, 10, 0)
	if err != nil || isLess {
		return
	}

	txnDialer := getTestTxnDialer()
	conn := exampleConnect(txnDialer, opts)
	defer func() { _ = conn.Close() }()

	stream, _ := conn.NewStream()

	// Begin transaction
	req = tarantool.NewBeginRequest()
	data, err := stream.Do(req).Get()
	if err != nil {
		fmt.Printf("Failed to Begin: %s", err.Error())
		return
	}
	fmt.Printf("Begin transaction: response is %#v\n", data)

	// Insert in stream
	req = tarantool.NewInsertRequest(spaceName).
		Tuple([]any{uint(2001), "rollback_hello", "rollback_world"})
	data, err = stream.Do(req).Get()
	if err != nil {
		fmt.Printf("Failed to Insert: %s", err.Error())
		return
	}
	fmt.Printf("Insert in stream: response is %#v\n", data)

	// Select not related to the transaction
	// while transaction is not committed
	// result of select is empty
	selectReq := tarantool.NewSelectRequest(spaceNo).
		Index(indexNo).
		Limit(1).
		Iterator(tarantool.IterEq).
		Key([]any{uint(2001)})
	data, err = conn.Do(selectReq).Get()
	if err != nil {
		fmt.Printf("Failed to Select: %s", err.Error())
		return
	}
	fmt.Printf("Select out of stream: response is %#v\n", data)

	// Select in stream
	data, err = stream.Do(selectReq).Get()
	if err != nil {
		fmt.Printf("Failed to Select: %s", err.Error())
		return
	}
	fmt.Printf("Select in stream: response is %#v\n", data)

	// Rollback transaction
	req = tarantool.NewRollbackRequest()
	data, err = stream.Do(req).Get()
	if err != nil {
		fmt.Printf("Failed to Rollback: %s", err.Error())
		return
	}
	fmt.Printf("Rollback transaction: response is %#v\n", data)

	// Select outside of transaction
	data, err = conn.Do(selectReq).Get()
	if err != nil {
		fmt.Printf("Failed to Select: %s", err.Error())
		return
	}
	fmt.Printf("Select after Rollback: response is %#v\n", data)
}

func ExampleBeginRequest_TxnIsolation() {
	var req tarantool.Request
	var err error

	// Tarantool supports streams and interactive transactions since version 2.10.0
	isLess, _ := test_helpers.IsTarantoolVersionLess(2, 10, 0)
	if err != nil || isLess {
		return
	}

	txnDialer := getTestTxnDialer()
	conn := exampleConnect(txnDialer, opts)
	defer func() { _ = conn.Close() }()

	stream, _ := conn.NewStream()

	// Begin transaction
	req = tarantool.NewBeginRequest().
		TxnIsolation(tarantool.ReadConfirmedLevel).
		Timeout(500 * time.Millisecond)
	data, err := stream.Do(req).Get()
	if err != nil {
		fmt.Printf("Failed to Begin: %s", err.Error())
		return
	}
	fmt.Printf("Begin transaction: response is %#v\n", data)

	// Insert in stream
	req = tarantool.NewInsertRequest(spaceName).
		Tuple([]any{uint(2001), "rollback_hello", "rollback_world"})
	data, err = stream.Do(req).Get()
	if err != nil {
		fmt.Printf("Failed to Insert: %s", err.Error())
		return
	}
	fmt.Printf("Insert in stream: response is %#v\n", data)

	// Select not related to the transaction
	// while transaction is not committed
	// result of select is empty
	selectReq := tarantool.NewSelectRequest(spaceNo).
		Index(indexNo).
		Limit(1).
		Iterator(tarantool.IterEq).
		Key([]any{uint(2001)})
	data, err = conn.Do(selectReq).Get()
	if err != nil {
		fmt.Printf("Failed to Select: %s", err.Error())
		return
	}
	fmt.Printf("Select out of stream: response is %#v\n", data)

	// Select in stream
	data, err = stream.Do(selectReq).Get()
	if err != nil {
		fmt.Printf("Failed to Select: %s", err.Error())
		return
	}
	fmt.Printf("Select in stream: response is %#v\n", data)

	// Rollback transaction
	req = tarantool.NewRollbackRequest()
	data, err = stream.Do(req).Get()
	if err != nil {
		fmt.Printf("Failed to Rollback: %s", err.Error())
		return
	}
	fmt.Printf("Rollback transaction: response is %#v\n", data)

	// Select outside of transaction
	data, err = conn.Do(selectReq).Get()
	if err != nil {
		fmt.Printf("Failed to Select: %s", err.Error())
		return
	}
	fmt.Printf("Select after Rollback: response is %#v\n", data)
}

func ExampleBeginRequest_IsSync() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	// Tarantool supports IS_SYNC flag for BeginRequest since version 3.1.0.
	isLess, err := test_helpers.IsTarantoolVersionLess(3, 1, 0)
	if err != nil || isLess {
		return
	}

	stream, err := conn.NewStream()
	if err != nil {
		fmt.Printf("error getting the stream: %s\n", err)
		return
	}

	// Begin transaction with synchronous mode.
	req := tarantool.NewBeginRequest().IsSync(true)
	resp, err := stream.Do(req).GetResponse()
	switch {
	case err != nil:
		fmt.Printf("error getting the response: %s\n", err)
	case resp.Header().Error != tarantool.ErrorNo:
		fmt.Printf("response error code: %s\n", resp.Header().Error)
	default:
		fmt.Println("Success.")
	}
}

func ExampleCommitRequest_IsSync() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	// Tarantool supports IS_SYNC flag for CommitRequest since version 3.1.0.
	isLess, err := test_helpers.IsTarantoolVersionLess(3, 1, 0)
	if err != nil || isLess {
		return
	}

	var req tarantool.Request

	stream, err := conn.NewStream()
	if err != nil {
		fmt.Printf("error getting the stream: %s\n", err)
		return
	}

	// Begin transaction.
	req = tarantool.NewBeginRequest()
	resp, err := stream.Do(req).GetResponse()
	switch {
	case err != nil:
		fmt.Printf("error getting the response: %s\n", err)
		return
	case resp.Header().Error != tarantool.ErrorNo:
		fmt.Printf("response error code: %s\n", resp.Header().Error)
		return
	}

	// Insert in stream.
	req = tarantool.NewReplaceRequest("test").Tuple([]any{1, "test"})
	resp, err = stream.Do(req).GetResponse()
	switch {
	case err != nil:
		fmt.Printf("error getting the response: %s\n", err)
		return
	case resp.Header().Error != tarantool.ErrorNo:
		fmt.Printf("response error code: %s\n", resp.Header().Error)
		return
	}

	// Commit transaction in sync mode.
	req = tarantool.NewCommitRequest().IsSync(true)
	resp, err = stream.Do(req).GetResponse()
	switch {
	case err != nil:
		fmt.Printf("error getting the response: %s\n", err)
	case resp.Header().Error != tarantool.ErrorNo:
		fmt.Printf("response error code: %s\n", resp.Header().Error)
	default:
		fmt.Println("Success.")
	}
}

func ExampleErrorNo() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	req := tarantool.NewPingRequest()
	resp, err := conn.Do(req).GetResponse()
	if err != nil {
		fmt.Printf("error getting the response: %s\n", err)
		return
	}

	if resp.Header().Error != tarantool.ErrorNo {
		fmt.Printf("response error code: %s\n", resp.Header().Error)
	} else {
		fmt.Println("Success.")
	}
	// Output:
	// Success.
}

func ExampleConnect() {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	dialer := tarantool.NetDialer{
		Address:  server,
		User:     "test",
		Password: "test",
	}

	conn, err := tarantool.Connect(ctx, dialer, tarantool.Opts{
		Timeout:     5 * time.Second,
		Concurrency: 32,
	})
	if err != nil {
		fmt.Println("No connection available")
		return
	}
	defer func() { _ = conn.Close() }()
	if conn != nil {
		fmt.Println("Connection is ready")
	}
	// Output:
	// Connection is ready
}

func ExampleConnect_reconnects() {
	dialer := tarantool.NetDialer{
		Address:  "127.0.0.1:3013",
		User:     "test",
		Password: "test",
	}

	opts := tarantool.Opts{
		Timeout:       5 * time.Second,
		Concurrency:   32,
		Reconnect:     time.Second,
		MaxReconnects: 10,
	}

	var conn *tarantool.Connection
	var err error

	for i := uint(0); i < opts.MaxReconnects; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		conn, err = tarantool.Connect(ctx, dialer, opts)
		cancel()
		if err == nil {
			break
		}
		time.Sleep(opts.Reconnect)
	}
	if err != nil {
		fmt.Println("No connection available")
		return
	}
	defer func() { _ = conn.Close() }()
	if conn != nil {
		fmt.Println("Connection is ready")
	}
	// Output:
	// Connection is ready
}

// ExampleOpts_Logger demonstrates how to configure a structured logger
// for the connection. By default, all log output is discarded.
func ExampleOpts_Logger() {
	dialer := tarantool.NetDialer{
		Address:  server,
		User:     "test",
		Password: "test",
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))

	opts := tarantool.Opts{
		Timeout: 5 * time.Second,
		Logger:  logger,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	conn, err := tarantool.Connect(ctx, dialer, opts)
	if err != nil {
		fmt.Println("No connection available")
		return
	}

	if conn != nil {
		defer func() { _ = conn.Close() }()
		fmt.Println("Connection is ready")
	}
	// Output:
	// Connection is ready
}

// Example demonstrates how to retrieve information with space schema.
func ExampleSchema() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	schema, err := tarantool.GetSchema(conn)
	if err != nil {
		fmt.Printf("unexpected error: %s\n", err.Error())
	}
	if schema.SpacesById == nil {
		fmt.Println("schema.SpacesById is nil")
	}
	if schema.Spaces == nil {
		fmt.Println("schema.Spaces is nil")
	}

	space1 := schema.Spaces["test"]
	space2 := schema.SpacesById[616]
	fmt.Printf("Space 1 ID %d %s\n", space1.Id, space1.Name)
	fmt.Printf("Space 2 ID %d %s\n", space2.Id, space2.Name)
	// Output:
	// Space 1 ID 617 test
	// Space 2 ID 616 schematest
}

// Example demonstrates how to update the connection schema.
func ExampleConnection_SetSchema() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	// Get the actual schema.
	schema, err := tarantool.GetSchema(conn)
	if err != nil {
		fmt.Printf("unexpected error: %s\n", err.Error())
	}
	// Update the current schema to match the actual one.
	conn.SetSchema(schema)
}

// Example demonstrates how to retrieve information with space schema.
func ExampleSpace() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	// Save Schema to a local variable to avoid races
	schema, err := tarantool.GetSchema(conn)
	if err != nil {
		fmt.Printf("unexpected error: %s\n", err.Error())
	}
	if schema.SpacesById == nil {
		fmt.Println("schema.SpacesById is nil")
	}
	if schema.Spaces == nil {
		fmt.Println("schema.Spaces is nil")
	}

	// Access Space objects by name or ID.
	space1 := schema.Spaces["test"]
	space2 := schema.SpacesById[616] // It's a map.
	fmt.Printf("Space 1 ID %d %s %s\n", space1.Id, space1.Name, space1.Engine)
	fmt.Printf("Space 1 ID %d %t\n", space1.FieldsCount, space1.Temporary)

	// Access index information by name or ID.
	index1 := space1.Indexes["primary"]
	index2 := space2.IndexesById[3] // It's a map.
	fmt.Printf("Index %d %s\n", index1.Id, index1.Name)

	// Access index fields information by index.
	indexField1 := index1.Fields[0] // It's a slice.
	indexField2 := index2.Fields[1] // It's a slice.
	fmt.Println(indexField1, indexField2)

	// Access space fields information by name or id (index).
	spaceField1 := space2.Fields["name0"]
	spaceField2 := space2.FieldsById[3]
	fmt.Printf("SpaceField 1 %s %s\n", spaceField1.Name, spaceField1.Type)
	fmt.Printf("SpaceField 2 %s %s\n", spaceField2.Name, spaceField2.Type)

	// Output:
	// Space 1 ID 617 test memtx
	// Space 1 ID 0 false
	// Index 0 primary
	// {0 unsigned} {2 string}
	// SpaceField 1 name0 unsigned
	// SpaceField 2 name3 unsigned
}

// ExampleConnection_Do demonstrates how to send a request and process
// a response.
func ExampleConnection_Do() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	// It could be any request.
	req := tarantool.NewReplaceRequest("test").
		Tuple([]any{int(1111), "foo", "bar"})

	// We got a future, the request actually not performed yet.
	future := conn.Do(req)

	// When the future receives the response, the result of the Future is set
	// and becomes available. We could wait for that moment with Future.Get()
	// or Future.GetTyped() methods.
	data, err := future.Get()
	if err != nil {
		fmt.Printf("Failed to execute the request: %s\n", err)
	} else {
		fmt.Println(data)
	}

	// Output:
	// [[1111 foo bar]]
}

// ExampleConnection_Do_failure demonstrates how to send a request and process
// failure.
func ExampleConnection_Do_failure() {
	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	// It could be any request.
	req := tarantool.NewCallRequest("not_exist")

	// We got a future, the request actually not performed yet.
	future := conn.Do(req)
	defer future.Release()

	// When the future receives the response, the result of the Future is set
	// and becomes available. We could wait for that moment with Future.Get(),
	// Future.GetResponse() or Future.GetTyped() methods.
	resp, err := future.GetResponse()
	if err != nil {
		fmt.Printf("Error in the future: %s\n", err)
	}
	// Optional step: check a response error.
	// It allows checking that response has or hasn't an error without decoding.
	if resp.Header().Error != tarantool.ErrorNo {
		fmt.Printf("Response error: %s\n", resp.Header().Error)
	}

	data, err := future.Get()
	if err != nil {
		fmt.Printf("Data: %v\n", data)
	}

	if err != nil {
		// We don't print the error here to keep the example reproducible.
		// fmt.Printf("Failed to execute the request: %s\n", err)
		if resp == nil {
			// Something happens in a client process (timeout, IO error etc).
			var clientErr tarantool.ClientError
			if errors.As(err, &clientErr) {
				fmt.Printf("Resp == nil, ClientErr = %s\n", clientErr)
			}
		} else {
			// Response exist. So it could be a Tarantool error or a decode
			// error. We need to check the error code.
			fmt.Printf("Error code from the response: %d\n", resp.Header().Error)
			if resp.Header().Error == tarantool.ErrorNo {
				fmt.Printf("Decode error: %s\n", err)
			} else {
				var serverErr tarantool.ServerError
				if errors.As(err, &serverErr) {
					fmt.Printf("Error code from the error: %d\n", serverErr.Code)
					fmt.Printf("Error short from the error: %s\n", serverErr.Code)
				}
			}
		}
	}

	// Output:
	// Response error: ER_NO_SUCH_PROC
	// Data: []
	// Error code from the response: 33
	// Error code from the error: 33
	// Error short from the error: ER_NO_SUCH_PROC
}

// To use prepared statements to query a tarantool instance, call NewPrepared.
func ExampleConnection_NewPrepared() {
	// Tarantool supports SQL since version 2.0.0
	isLess, err := test_helpers.IsTarantoolVersionLess(2, 0, 0)
	if err != nil || isLess {
		return
	}

	dialer := tarantool.NetDialer{
		Address:  "127.0.0.1:3013",
		User:     "test",
		Password: "test",
	}
	opts := tarantool.Opts{
		Timeout: 5 * time.Second,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	conn, err := tarantool.Connect(ctx, dialer, opts)
	if err != nil {
		fmt.Printf("Failed to connect: %s", err.Error())
	}

	stmt, err := conn.NewPrepared("SELECT 1")
	if err != nil {
		fmt.Printf("Failed to connect: %s", err.Error())
	}

	executeReq := tarantool.NewExecutePreparedRequest(stmt)
	unprepareReq := tarantool.NewUnprepareRequest(stmt)

	_, err = conn.Do(executeReq).Get()
	if err != nil {
		fmt.Printf("Failed to execute prepared stmt")
	}

	_, err = conn.Do(unprepareReq).Get()
	if err != nil {
		fmt.Printf("Failed to prepare")
	}
}

func ExampleConnection_NewWatcher() {
	const key = "foo"
	const value = "bar"

	// Tarantool watchers since version 2.10
	isLess, err := test_helpers.IsTarantoolVersionLess(2, 10, 0)
	if err != nil || isLess {
		return
	}

	dialer := tarantool.NetDialer{
		Address:  "127.0.0.1:3013",
		User:     "test",
		Password: "test",
		// You can require the feature explicitly.
		RequiredProtocolInfo: tarantool.ProtocolInfo{
			Features: []iproto.Feature{iproto.IPROTO_FEATURE_WATCHERS},
		},
	}

	opts := tarantool.Opts{
		Timeout:       5 * time.Second,
		Reconnect:     5 * time.Second,
		MaxReconnects: 3,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	conn, err := tarantool.Connect(ctx, dialer, opts)
	if err != nil {
		fmt.Printf("Failed to connect: %s\n", err)
		return
	}
	defer func() { _ = conn.Close() }()

	callback := func(event tarantool.WatchEvent) {
		fmt.Printf("event connection: %s\n", event.Conn.Addr())
		fmt.Printf("event key: %s\n", event.Key)
		fmt.Printf("event value: %v\n", event.Value)
	}
	watcher, err := conn.NewWatcher(key, callback)
	if err != nil {
		fmt.Printf("Failed to connect: %s\n", err)
		return
	}
	defer watcher.Unregister()

	_, _ = conn.Do(tarantool.NewBroadcastRequest(key).Value(value)).Get()
	time.Sleep(time.Second)
}

// ExampleConnection_CloseGraceful_force demonstrates how to force close
// a connection with graceful close in progress after a while.
func ExampleConnection_CloseGraceful_force() {
	conn := exampleConnect(dialer, opts)

	eval := `local fiber = require('fiber')
	local time = ...
	fiber.sleep(time)
`
	req := tarantool.NewEvalRequest(eval).Args([]any{10})
	fut := conn.Do(req)

	done := make(chan struct{})
	go func() {
		_ = conn.CloseGraceful()
		fmt.Println("Connection.CloseGraceful() done!")
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		fmt.Println("Force Connection.Close()!")
		_ = conn.Close()
	}
	<-done

	fmt.Println("Result:")
	fmt.Println(fut.Get())
	// Output:
	// Force Connection.Close()!
	// Connection.CloseGraceful() done!
	// Result:
	// [] connection closed: connection closed by client
}

func ExampleWatchOnceRequest() {
	const key = "foo"
	const value = "bar"

	// WatchOnce request present in Tarantool since version 3.0
	isLess, err := test_helpers.IsTarantoolVersionLess(3, 0, 0)
	if err != nil || isLess {
		return
	}

	conn := exampleConnect(dialer, opts)
	defer func() { _ = conn.Close() }()

	_, _ = conn.Do(tarantool.NewBroadcastRequest(key).Value(value)).Get()

	data, err := conn.Do(tarantool.NewWatchOnceRequest(key)).Get()
	if err != nil {
		fmt.Printf("Failed to execute the request: %s\n", err)
	} else {
		fmt.Println(data)
	}
}

// ExamplePoolAllocator demonstrates how to use PoolAllocator for
// buffer pooling to reduce memory allocations when working with
// a connection.
func ExamplePoolAllocator() {
	// Create a pool allocator with pools for 256, 1024, and 4096 byte slices.
	// Exponents must be sorted in ascending order and in range [0, 31].
	allocator, err := tarantool.NewPoolAllocator([]int{8, 10, 12})
	if err != nil {
		fmt.Printf("Failed to create allocator: %s\n", err)
		return
	}

	// Use the allocator with a connection.
	optsWithAlloc := opts
	optsWithAlloc.Allocator = allocator

	conn := exampleConnect(dialer, optsWithAlloc)
	defer func() { _ = conn.Close() }()

	// Insert a tuple.
	fut := conn.Do(tarantool.NewReplaceRequest("test").
		Tuple([]any{uint(1111), "hello", "world"}))
	_, err = fut.Get()
	if err != nil {
		fmt.Printf("Failed to replace: %s\n", err)
		return
	}
	// Release the buffer back to the pool after use.
	fut.Release()

	// Select the tuple - the allocator will be used for response buffers.
	fut = conn.Do(tarantool.NewSelectRequest("test").
		Index("primary").
		Key(tarantool.UintKey{1111}))
	data, err := fut.Get()
	if err != nil {
		fmt.Printf("Failed to select: %s\n", err)
		return
	}
	fmt.Println(data)
	// Release the buffer back to the pool after use.
	fut.Release()

	// Output:
	// [[1111 hello world]]
}

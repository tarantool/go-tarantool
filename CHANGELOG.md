# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)
and this project adheres to [Semantic
Versioning](http://semver.org/spec/v2.0.0.html) except to the first release.

## [Unreleased]

### Added

- Add `ThreadID()` setter to public requests to select a serving thread:
  the id is sent in the `IPROTO_THREAD_ID` request header. The `0` id routes
  a request to the transaction thread (the default behavior), a non-zero id
  routes `call`/`eval` requests to an application thread and requires
  Tarantool >= 3.7.1 (#614).
  Note: using `ThreadID()` with a non-zero id is incompatible with Tarantool
  2.x–3.6.x (returns ER_INVALID_MSGPACK). Tarantool 1.10.x ignores the field.
  Only send `IPROTO_THREAD_ID` when connecting to Tarantool >= 3.7.1.
- Add `Thread()` method to the `Request` interface, so custom request
  implementations need to be updated (#614).
- Support `crud.atomic_batch` request.
- Support `crud.locate` request.
- Support `crud.storage_call` and `crud.storage_call_many` requests.
* `FileDialer` connects over an existing socket file without taking ownership
  of it. On Windows this requires Go 1.25 or newer.
* `Connection.ServerGreeting()` returns the greeting of the current
  connection without a data race. The `Connection.Greeting` field is
  deprecated: a plain field read cannot be synchronized with the reconnect
  that replaces it.
- Add the `ConnEvent.Err` field: the reason of a `Disconnected` or `Closed`
  event, such as a network error or `ErrConnectionClosed` for an explicit
  `Close`.
- Add `Connection.InFlight()` method that returns the number of requests
  that are sent through the connection and are not completed yet.

### Changed

* `FdDialer` supports Unix and WASI Preview 1. On WASI it takes ownership
  of the inherited descriptor for a single dial. Disable reconnect and do
  not reuse the fd. On Windows and Plan 9, `FdDialer` now returns
  `errors.ErrUnsupported`. On Windows, use `FileDialer` with Go 1.25+.
* `Future.Release()` is a no-op for a future whose request has not completed
  yet. Releasing such a future recycled an object that was still linked into
  the list of pending requests, which lost the request and made
  `CloseGraceful()` wait for it forever.

### Fixed

* An unknown `datetime.Interval.Adjust` value was silently replaced: encoded
  as `excess`, decoded as `NoneAdjust` and treated as `NoneAdjust` by
  `datetime.Datetime.Add()` and `datetime.Datetime.Sub()`. All of them now
  return an error naming the unknown value (#609).
* `datetime.Interval.UnmarshalMsgpack()` left the receiver partially
  decoded on error. The receiver is now left unchanged (#609).
* A data race between two reader goroutines of one connection: the length
  buffer and the msgpack decoder were per-connection fields, while a
  writer-initiated reconnect starts a new reader before the previous one
  has finished draining the data buffered by the broken connection.
* `Connection.Addr()` no longer blocks for the duration of a reconnect
  attempt: the address is published atomically instead of being guarded by
  the connection mutex.
* A data race on the server protocol info and greeting, rewritten on every
  reconnect while `ProtocolInfo()`, `NewWatcher()`, `SetSchema()` and
  `ConnectionPool` read them without synchronization.
* `FdDialer` could close the caller's socket descriptor during garbage
  collection, causing later dials to fail with `bad file descriptor`.
* With `RLimitWait`, reconnect and `Close()` could hang if the internal
  `box.shutdown` subscription waited for a rate limit slot or for another
  subscription to the same key.
* A failure to subscribe to the `box.shutdown` event no longer fails a dial
  and no longer leaves the connection connected without a `Connected`
  notification; the failure is logged and the subscription is retried on the
  next reconnect.
* The counter of active requests could drift below zero when a reconnect
  completed a request that `send()` was still processing, after which
  `CloseGraceful()`, which waits for exactly zero, never returned.
* A request refused with `Opts.RateLimit` and `RLimitAction: RLimitDrop`
  (on a closed, disconnected or shutting down connection, or with an already
  cancelled context) leaked its rate limit slot, so after `Opts.RateLimit`
  such requests every request failed with `CodeRateLimited`, even after a
  successful reconnect.
* A reconnect that completed requests waiting for a rate limit token with
  `RLimitAction: RLimitWait` took the tokens of other requests or, with none
  left, hung the connection forever.
* `test_helpers.RestartTarantool()` panicked instead of returning an error
  when the instance failed to start again.
* `test_helpers.StartTarantool()` kept retrying to connect for the whole
  `ConnectRetry` period after the tarantool process had already exited, and
  terminated the test binary if the process exited with status 0. It now
  reports the failure as soon as the process is gone.
* `test_helpers.StopTarantool()`, `test_helpers.StopTarantoolWithCleanup()`
  and `TarantoolInstance.Stop()` are no-ops for a nil instance instead of
  panicking.
* `tcs.Start()` left the spawned tarantool running when it failed to connect
  to it.
* A malformed response could crash the whole client process: a length of an
  array or a map was trusted, so several bytes were enough to exhaust the
  memory, and nested values could overflow the stack. The structure of a
  response is now checked before decoding, and a malformed one is an error.
  Values nested deeper than 10000 levels are not supported. A decoder of a
  custom extension type must read exactly its payload.
* A panic on decoding of a response with unexpected data. It is an error now:
  a map key of an unhashable type (an array, for example), `nil` instead of
  a UUID, a datetime, an interval, a decimal or an Arrow value in a typed
  response, a duplicate key, a `nil` stack of errors, a `nil` list of protocol
  features, a `nil` space in a schema, SQL metadata with unexpected types,
  CRUD results with a `nil` list, and a greeting with a short salt.
* `datetime.Interval` and UUID decoders ignored the size of the encoded value,
  so a malformed value affected decoding of the values that follow it.
* SQL metadata decoding now uses the column name for a `nil` span, as
  specified by Tarantool.
* UUID, datetime, decimal and Arrow decoders reported an unexpected end of
  stream when a reader returned a complete value in multiple reads.
* `decimal.Decimal.UnmarshalMsgpack()` and
  `datetime.Datetime.UnmarshalMsgpack()` panicked on too short data. A decimal
  number with an exponent that Tarantool does not support is an error now.
* `crud.UnflattenRows()` and `Exists()`, `State()` and `Identify()` methods of
  `queue.Queue` panicked on unexpected data.
* Errors about an unexpected response no longer include the received values:
  their string representation could take gigabytes.

## [v3.0.2] - 2026-09-10

This patch release fixes lost or stuck requests, occasional panics, and a
data race on `Connection.Addr()` that could surface after a connection drop
(server restart, network blip) while requests were in-flight.

### Fixed

* Lost or stuck requests, and occasional panics, after a connection drop
  (server restart, network blip) while requests were in-flight and the
  documented `Do` → `Get` → `Release` lifecycle was used (#600).
* A data race on `Connection.Addr()` that could be triggered when the
  connection was reconnecting in the background (e.g. after a server
  restart or a transient network failure) while the user code was
  concurrently calling `Addr()` to log or inspect the endpoint (#601).

## [v3.0.1] - 2026-08-19

This patch release fixes two data races in the connection's `Future` handling
that could surface as "unlock of unlocked mutex" panics under concurrent
context cancellation and `Future.Release()`.

### Fixed

* A data race that could cause "unlock of unlocked mutex" panics when
  a request's context was cancelled concurrently with response arrival and
  future release.
* A data race when `Future.Release()` was called right after
  `Future.WaitChan()` closed, which could cause "unlock of unlocked mutex"
  panics.

## [v3.0.0] - 2026-06-08

v3 redesigns the connector for a simpler, more idiomatic Go experience.

Logging plugs into `*slog.Logger` — no custom interface.

Error handling now works the way Go expects: `errors.Is` and `errors.As`
just work — write `if errors.Is(err, tarantool.ErrTimeouted)` instead of
comparing numeric codes. Context cancellation errors carry `ctx.Cause()`,
so the underlying reason is always inspectable.

Request builders return immutable values, safe to share across goroutines
without defensive copying.

For high-throughput workloads, the new `Allocator` interface and
`Future.Release()` give you explicit control over buffer reuse — push
allocations out of the hot path. `Future` and `Stream` became opaque
interfaces, hiding internals and giving us freedom to evolve them.

Requires Go 1.24. See [MIGRATION.md](./MIGRATION.md) for upgrade details.

### Added

* New types for MessagePack extensions compatible with go-option (#459).
* Added `box.MustNew` wrapper for `box.New` without an error (#448).
* Added missing IPROTO feature flags to greeting negotiation
  (iproto.IPROTO_FEATURE_IS_SYNC, iproto.IPROTO_FEATURE_INSERT_ARROW) (#466).
* Added Future.cond (sync.Cond) and Future.finished bool. Added Future.finish()
  marks Future as done (#496).
* Added function String() for type datetime (#322).
* New `Future` interface (#470).
* Method `Release` for `Future` and `Response` interface that allows to free
  used data directly by calling (#493).
* Resources allocated for a `Future` object created by the `Connection` type
  could be released with the `Future.Release()` call (#493).
* Added function String() for type interval (#322).
* New `Allocator` interface for custom allocation of response buffers (#493).
* New `PoolAllocator` type that implements `Allocator` using sync.Pool for
  power-of-two sized byte slices (#493).
* New `Opts.Allocator` option to configure a custom allocator for a connection
  (#493).
* Method String() for type decimal.Decimal (#322).
* New `T` interface compatible with testing.T methods to make testing easier,
  `test_helpers` updated with it (#474).
* New `MockDoer` interface for custom `Doer` testing with builder pattern
  methods: `AddResponse`, `AddResponseRaw`, `AddResponseError`, `Requests`
  (#487).
* New `MockRequestNamed` type for verifying specific requests in tests (#574).
* New `test_helpers.ExecuteOnAll` function to execute operations on all
  instances in parallel with context support (#485).
* New `(*test_helpers.TarantoolInstance).LogTail()` method that returns the
  last 50 lines of captured tarantool stdout/stderr (#587).
* New `test_helpers.DumpLogsIfFailed(t, inst)` helper that prints the captured
  tarantool log via `t.Logf` when the test failed — intended for `defer
  test_helpers.DumpLogsIfFailed(t, inst)` after a successful `StartTarantool`
  (#587).

### Changed

* All top-level `New*Request()` constructors now return values instead of
  pointers. All methods on request types use value receivers and return values,
  enabling immutable builder-style chaining (#584).
* Renamed value constructors `Make*` to `New*` for naming consistency across
  the connector (#584). Affects `crud.Make*Request` (now `crud.New*Request`),
  `datetime.MakeDatetime` (now `datetime.NewDatetime`), `decimal.MakeDecimal`
  and `decimal.MakeDecimalFromString` (now `decimal.NewDecimal` and
  `decimal.NewDecimalFromString`), `decimal.MustMakeDecimal` (now
  `decimal.MustNewDecimal`), `arrow.MakeArrow` (now `arrow.NewArrow`), and
  `crud.MakeResult` (now `crud.NewResult`).
* Removed intermediate `spaceRequest`, `spaceIndexRequest` types — `space` and
  `index` fields are now inlined directly into each request struct. The same
  flattening was applied to `crud.spaceRequest` (#584).
* Required Go version is `1.24` now (#456).
* Error types redesigned around `errors.Is` / `errors.As` (#469):
  `tarantool.Error` renamed to `tarantool.ServerError`; the seven legacy
  client error code constants are now package-level `error` sentinels
  (`ErrConnectionClosed`, `ErrTimeouted`, ...) with numeric forms exposed
  as `tarantool.Code*`; `ClientError` gained a `Cause` field that wraps
  the underlying I/O error; `ClientError.Temporary()` removed in favour
  of `tarantool.IsRetryableError(err)` / `errors.Is(err, ErrRetryable)`.
  See MIGRATION.md.
* `test_helpers.MockDoer` is now an interface instead of a struct (#487). The
  `Requests` field became a method `Requests()`. The `NewMockDoer()`
  constructor now returns the interface and uses a builder pattern. Old
  `NewMockDoer(t, ...interface{})` is removed. Use `NewMockDoer(t)`, then chain
  `AddResponseRaw()`, `AddResponseError()`, `AddResponse()` to configure
  responses.
* `box.New` returns an error instead of panic (#448).
* Now cases of `<-ctx.Done()` returns wrapped error provided by `ctx.Cause()`.
  Allows you compare it using `errors.Is/As` (#457).
* Removed deprecated `pool` methods, related interfaces and tests are updated
  (#478).
* Removed deprecated `box.session.push()` support: Future.AppendPush() and
  Future.GetIterator() methods, ResponseIterator and TimeoutResponseIterator
  types, Future.pushes[], Future.ready (#480, #497).
* `LogAppendPushFailed` replaced with `LogBoxSessionPushUnsupported` (#480).
* Removed deprecated `Connection` methods, related interfaces and tests are
  updated (#479).
* Replaced the use of optional types in crud with go-option library (#492).
* Future.done replaced with Future.cond (sync.Cond) + Future.finished bool
  (#496).
* `Future` transform into `future` that implements interface `Future` and
  become private, `SetError` and `SetResponse` become private (#470).
* `ConnectionPool.Close()` returns a single error value, combining multiple
  errors using errors.Join() (#540).
* `test_helpers.CheckPoolStatuses` and `test_helpers.ProcessListenOnInstance`
  now accept typed arguments (`CheckStatusesArgs` and `ListenOnInstanceArgs`
  respectively) instead of `interface{}` (#485).
* `ConnectionPool.ConnectWithOpts()`, `ConnectionPool.Connect()` and
  `ConnectionPool.Add()` now return an error if `tarantool.Opts.Reconnect`,
  `tarantool.Opts.MaxReconnects` or `tarantool.Opts.Notify` options are set for
  an instance connection (#581). These options conflict with the pool's own
  reconnection logic and produce misleading events. Use
  `pool.ConnectionHandler` to track connection availability instead of
  `tarantool.Opts.Notify`. All validation errors are combined using
  `errors.Join` and can be checked with `errors.Is`.
* Rename `pool.ConnectionPool` to `pool.Pool`, `pool.ConnectionHandler` to
  `pool.Handler`, `pool.ConnectionInfo` to `pool.Info`,
  `pool.ConnectionInfo.ConnRole` to `pool.Info.Role` (#580).
* Rename `pool.Pool.GetInfo()` to `pool.Pool.Info()` (#580).
* Rename `pool.Pool.DoInstance()` to `pool.Pool.DoOn()` (#580).
* Rename `pool.Connect()` to `pool.New()`, `pool.ConnectWithOpts()` to
  `pool.NewWithOpts()` (#580).
* Rename `pool` enum constants to use prefix: `ANY` → `ModeAny`, `RW` →
  `ModeRW`, `RO` → `ModeRO`, `PreferRW` → `ModePreferRW`, `PreferRO` →
  `ModePreferRO`, `UnknownRole` → `RoleUnknown`, `MasterRole` → `RoleMaster`,
  `ReplicaRole` → `RoleReplica` (#580).
* Replaced custom `Logger` interface with `*slog.Logger` from the standard
  library (#504). The `Logger` interface, `ConnLogKind` type, and its constants
  (`LogReconnectFailed`, `LogLastReconnectFailed`, `LogUnexpectedResultId`,
  `LogWatchEventReadFailed`, `LogBoxSessionPushUnsupported`) are removed. Use
  `Opts.Logger *slog.Logger` instead. Pool `Opts.Logger *slog.Logger` replaces
  direct `log.Printf` calls that were not customizable. By default, logs are
  discarded (silent). See MIGRATION.md for details.
* `Stream` struct fields `Id` and `Conn` are now unexported, making `Stream` an
  opaque handle. Neither the stream identifier nor the underlying connection is
  reachable from outside the package (#471).

### Removed

* Deprecated `NewCall16Request` and `NewCall17Request` constructors. Use
  `NewCallRequest` instead (#579).
* `test_helpers.Retry` function. Use `assert.Eventually` from testify instead.
  `test_helpers.WaitUntilReconnected` reimplemented without `Retry` (#485).
* `Logger` interface and `defaultLogger` type — replaced by `*slog.Logger`
  (#504).
* `ConnLogKind` type and its constants — log messages are now identified by
  string constants in `log.go` (#504).

### Fixed

* Fixed the fluctuating behavior of the TestConnectionHandlerOpenUpdateClose
  test by increasing the waiting time (#502).
* On Linux, tarantool processes started by `test_helpers.StartTarantool` are
  now terminated when the parent test process dies, preventing leaked instances
  after a panic (#586).
* `test_helpers.StartTarantool` now captures the last lines of the spawned
  tarantool's stdout/stderr and includes them in the returned error when
  startup fails, so test failures show the underlying tarantool error directly
  instead of just "exit status 1" or a connection timeout (#587).
* Reordered tests to defer `test_helpers.StopTarantoolWithCleanup` only after
  asserting `StartTarantool` did not return an error, so a failed start no
  longer panics with a nil-pointer dereference in the deferred cleanup (#586).

## [v2.4.1] - 2025-10-16

This maintenance release marks the end of active development on the `v2`
branch.

## [v2.4.0] - 2025-07-11

This release focuses on adding schema/user/session operations, synchronous
transaction flag handling, and fixes watcher panic.

### Added

- Implemented all box.schema.user operations requests and sugar
  interface (#426).
- Implemented box.session.su request and sugar interface only for current
  session granting (#426).
- Defined `ErrConcurrentSchemaUpdate` constant for "concurrent schema update"
  error (#404).
  Now you can check this error with
  `errors.Is(err, tarantool.ErrConcurrentSchemaUpdate)`.
- Implemented support for `IPROTO_IS_SYNC` flag in stream transactions,
  added `IsSync(bool)` method for `BeginRequest`/`CommitRequest` (#447).


### Fixed

- Fixed panic when calling NewWatcher() during reconnection or after
  connection is closed (#438).

## [v2.3.2] - 2025-04-14

This release improves the logic of `Connect` and `pool.Connect` in case of a
hung I/O connection.

### Changed

- Previously, `pool.Connect` attempted to establish a connection one after
  another instance. It could cause the entire chain to hang if one connection
  hanged. Now connections are established in parallel. After the first
  successful connection, the remaining connections wait with a timeout of
  `pool.Opts.CheckTimeout` (#444).

### Fixed

- Connect() may not cancel Dial() call on context expiration if network
  connection hangs (#443).
- pool.Connect() failed to connect to any instance if a first instance
  connection hangs (#444).

## [v2.3.1] - 2025-04-03

The patch releases fixes expected Connect() behavior and reduces allocations.

### Added

- A usage of sync.Pool of msgpack.Decoder saves 2 object allocations per
  a response decoding (#440).

### Changed

- Connect() now retry the connection if a failure occurs and
  opts.Reconnect > 0. The number of attempts is equal to opts.MaxReconnects
  or unlimited if opts.MaxReconnects == 0. Connect() blocks until a connection
  is established, the context is cancelled, or the number of attempts is
  exhausted (#436).

## [v2.3.0] - 2025-03-11

The release extends box.info responses and ConnectionPool.GetInfo return data.

Be careful, we have changed the test_helpers package a little since we do not
support backward compatibility for it.

### Added

- Extend box with replication information (#427).
- The Instance info has been added to ConnectionInfo for ConnectionPool.GetInfo
  response (#429).
- Added helpers to run Tarantool config storage (#431).

### Changed

- Changed helpers API `StartTarantool` and `StopTarantool`, now it uses
  pointer on `TarantoolInstance`:
  * `StartTarantool()` returns `*TarantoolInstance`;
  * `StopTarantool()` and `StopTarantoolWithCleanup()` accepts
    `*TarantoolInstance` as arguments.
- Field `Cmd` in `TarantoolInstance` struct declared as deprecated.
  Suggested `Wait()`, `Stop()` and `Signal()` methods as safer to use
  instead of direct `Cmd.Process` access (#431).

### Fixed

- Test helpers does not detect a fail to start a Tarantool instance if
  another Tarantool instance already listens a port (#431).

## [v2.2.1] - 2024-12-17

The release fixes a schema lost after a reconnect.

### Fixed

- `unable to use an index name because schema is not loaded` error after
  a reconnect (#424).

## [v2.2.0] - 2024-12-16

The release introduces the IPROTO_INSERT_ARROW request (arrow.InsertRequest)
and a request to archive `box.info` values (box.InfoRequest). Additionally, it
includes some improvements to logging.

### Added

- Error logging to `ConnectionPool.Add()` in case, when unable to establish
  connection and ctx is not canceled (#389).
- Error logging for error case of `ConnectionPool.tryConnect()` calls in
  `ConnectionPool.controller()` and `ConnectionPool.reconnect()` (#389).
- Methods that are implemented but not included in the pooler interface (#395).
- Implemented stringer methods for pool.Role (#405).
- Support the IPROTO_INSERT_ARROW request (#399).
- A simple implementation of using the box interface (#410).

### Changed

- More informative request canceling: log the probable reason for unexpected
  request ID and add request ID info to context done error message (#407).

## [v2.1.0] - 2024-03-06

The small release improves the ConnectionPool. The ConnectionPool now does not
require execute access for `box.info` from a user for Tarantool >= 3.0.0.

### Changed

- `execute` access for `box.info` is no longer required for ConnectionPool
  for a Tarantool version >= 3.0.0 (#380).

### Fixed

- `ConnectionPool.Remove()` does not notify a `ConnectionHandler` after
  an instance is already removed from the pool (#385).

## [v2.0.0] - 2024-02-12

There are a lot of changes in the new major version. The main ones:

* The `go_tarantool_call_17` build tag is no longer needed, since by default
  the `CallRequest` is `Call17Request`.
* The `go_tarantool_msgpack_v5` build tag is no longer needed, since only the
  `msgpack/v5` library is used.
* The `go_tarantool_ssl_disable` build tag is no longer needed, since the
  connector is no longer depends on `OpenSSL` by default. You could use the
  external library [go-tlsdialer](https://github.com/tarantool/go-tlsdialer) to
  create a connection with the `ssl` transport.
* Required Go version is `1.20` now.
* The `Connect` function became more flexible. It now allows to create a
  connection with cancellation and a custom `Dialer` implementation.
* It is required to use `Request` implementation types with the `Connection.Do`
  method instead of `Connection.<Request>` methods.
* The `connection_pool` package renamed to `pool`.

See the [migration guide](./MIGRATION.md) for more details.

### Added

- Type() method to the Request interface (#158).
- Enumeration types for RLimitAction/iterators (#158).
- IsNullable flag for Field (#302).
- More linters on CI (#310).
- Meaningful description for read/write socket errors (#129).
- Support `operation_data` in `crud.Error` (#330).
- Support `fetch_latest_metadata` option for crud requests with
  metadata (#335).
- Support `noreturn` option for data change crud requests (#335).
- Support `crud.schema` request (#336, #351).
- Support `IPROTO_WATCH_ONCE` request type for Tarantool
  version >= 3.0.0-alpha1 (#337).
- Support `yield_every` option for crud select requests (#350).
- Support `IPROTO_FEATURE_SPACE_AND_INDEX_NAMES` for Tarantool
  version >= 3.0.0-alpha1 (#338). It allows to use space and index names
  in requests instead of their IDs.
- `GetSchema` function to get the actual schema (#7).
- Support connection via an existing socket fd (#321).
- `Header` struct for the response header (#237). It can be accessed via
  `Header()` method of the `Response` interface.
- `Response` method added to the `Request` interface (#237).
- New `LogAppendPushFailed` connection log constant (#237).
  It is logged when connection fails to append a push response.
- `ErrorNo` constant that indicates that no error has occurred while getting
  the response (#237).
- Ability to mock connections for tests (#237). Added new types `MockDoer`,
  `MockRequest` to `test_helpers`.
- `AuthDialer` type for creating a dialer with authentication (#301).
- `ProtocolDialer` type for creating a dialer with `ProtocolInfo` receiving and
  check (#301).
- `GreetingDialer` type for creating a dialer, that fills `Greeting` of a
  connection (#301).
- New method `Pool.DoInstance` to execute a request on a target instance in
  a pool (#376).

### Changed

- connection_pool renamed to pool (#239).
- Use msgpack/v5 instead of msgpack.v2 (#236).
- Call/NewCallRequest = Call17/NewCall17Request (#235).
- Change encoding of the queue.Identify() UUID argument from binary blob to
  plain string. Needed for upgrade to Tarantool 3.0, where a binary blob is
  decoded to a varbinary object (#313).
- Use objects of the Decimal type instead of pointers (#238).
- Use objects of the Datetime type instead of pointers (#238).
- `connection.Connect` no longer return non-working
  connection objects (#136). This function now does not attempt to reconnect
  and tries to establish a connection only once. Function might be canceled
  via context. Context accepted as first argument.
  `pool.Connect` and `pool.Add` now accept context as the first argument, which
  user may cancel in process. If `pool.Connect` is canceled in progress, an
  error will be returned. All created connections will be closed.
- `iproto.Feature` type now used instead of `ProtocolFeature` (#337).
- `iproto.IPROTO_FEATURE_` constants now used instead of local `Feature`
  constants for `protocol` (#337).
- Change `crud` operations `Timeout` option type to `crud.OptFloat64`
  instead of `crud.OptUint` (#342).
- Change all `Upsert` and `Update` requests to accept `*tarantool.Operations`
  as `ops` parameters instead of `interface{}` (#348).
- Change `OverrideSchema(*Schema)` to `SetSchema(Schema)` (#7).
- Change values, stored by pointers in the `Schema`, `Space`, `Index` structs,
  to be stored by their values (#7).
- Make `Dialer` mandatory for creation a single connection (#321).
- Remove `Connection.RemoteAddr()`, `Connection.LocalAddr()`.
  Add `Addr()` function instead (#321).
- Remove `Connection.ClientProtocolInfo`, `Connection.ServerProtocolInfo`.
  Add `ProtocolInfo()` function, which returns the server protocol info (#321).
- `NewWatcher` checks the actual features of the server, rather than relying
  on the features provided by the user during connection creation (#321).
- `pool.NewWatcher` does not create watchers for connections that do not
  support it (#321).
- Rename `pool.GetPoolInfo` to `pool.GetInfo`. Change return type to
  `map[string]ConnectionInfo` (#321).
- `Response` is now an interface (#237).
- All responses are now implementations of the `Response` interface (#237).
  `SelectResponse`, `ExecuteResponse`, `PrepareResponse`, `PushResponse` are
  part of a public API. `Pos()`, `MetaData()`, `SQLInfo()` methods created for
  them to get specific info.
  Special types of responses are used with special requests.
- `IsPush()` method is added to the response iterator (#237). It returns
  the information if the current response is a `PushResponse`.
  `PushCode` constant is removed.
- Method `Get` for `Future` now returns response data (#237). To get the actual
  response new `GetResponse` method has been added. Methods `AppendPush` and
  `SetResponse` accept response `Header` and data as their arguments.
- `Future` constructors now accept `Request` as their argument (#237).
- Operations `Ping`, `Select`, `Insert`, `Replace`, `Delete`, `Update`,
  `Upsert`, `Call`, `Call16`, `Call17`, `Eval`, `Execute` of a `Connector` and
  `Pooler` return response data instead of an actual responses (#237).
- Renamed `StrangerResponse` to `MockResponse` (#237).
- `pool.Connect`, `pool.ConnetcWithOpts` and `pool.Add` use a new type
  `pool.Instance` to determinate connection options (#356).
- `pool.Connect`, `pool.ConnectWithOpts` and `pool.Add` add connections to
  the pool even it is unable to connect to it (#372).
- Required Go version updated from `1.13` to `1.20` (#378).

### Deprecated

- All Connection.<Request>, Connection.<Request>Typed and
  Connection.<Request>Async methods. Instead you should use requests objects +
  Connection.Do() (#241).
- All ConnectionPool.<Request>, ConnectionPool.<Request>Typed and
  ConnectionPool.<Request>Async methods. Instead you should use requests
  objects + ConnectionPool.Do() (#241).
- box.session.push() usage: Future.AppendPush() and Future.GetIterator()
  methods, ResponseIterator and TimeoutResponseIterator types (#324).

### Removed

- multi subpackage (#240).
- msgpack.v2 support (#236).
- pool/RoundRobinStrategy (#158).
- DeadlineIO (#158).
- UUID_extId (#158).
- IPROTO constants (#158).
- Code() method from the Request interface (#158).
- `Schema` field from the `Connection` struct (#7).
- `OkCode` and `PushCode` constants (#237).
- SSL support (#301).
- `Future.Err()` method (#382).

### Fixed

- Flaky decimal/TestSelect (#300).
- Race condition at roundRobinStrategy.GetNextConnection() (#309).
- Incorrect decoding of an MP_DECIMAL when the `scale` value is
  negative (#314).
- Incorrect options (`after`, `batch_size` and `force_map_call`) setup for
  crud.SelectRequest (#320).
- Incorrect options (`vshard_router`, `fields`, `bucket_id`, `mode`,
  `prefer_replica`, `balance`) setup for crud.GetRequest (#335).
- Tests with crud 1.4.0 (#336).
- Tests with case sensitive SQL (#341).
- Splice update operation accepts 3 arguments instead of 5 (#348).
- Unable to use a slice of custom types as a slice of tuples or objects for
  `crud.*ManyRequest/crud.*ObjectManyRequest` (#365).

## [v1.12.0] - 2023-06-07

The release introduces the ability to gracefully close Connection
and ConnectionPool and also provides methods for adding or removing an endpoint
from a ConnectionPool.

### Added

- Connection.CloseGraceful() unlike Connection.Close() waits for all
  requests to complete (#257).
- ConnectionPool.CloseGraceful() unlike ConnectionPool.Close() waits for all
  requests to complete (#257).
- ConnectionPool.Add()/ConnectionPool.Remove() to add/remove endpoints
  from a pool (#290).

### Changed

### Fixed

- crud tests with Tarantool 3.0 (#293).
- SQL tests with Tarantool 3.0 (#295).

## [v1.11.0] - 2023-05-18

The release adds pagination support and wrappers for the
[crud](https://github.com/tarantool/crud) module.

### Added

- Support pagination (#246).
- A Makefile target to test with race detector (#218).
- Support CRUD API (#108).
- An ability to replace a base network connection to a Tarantool
  instance (#265).
- Missed iterator constant (#285).

### Changed

- queue module version bumped to 1.3.0 (#278).

### Fixed

- Several non-critical data race issues (#218).
- Build on Apple M1 with OpenSSL (#260).
- ConnectionPool does not properly handle disconnection with Opts.Reconnect
  set (#272).
- Watcher events loss with a small per-request timeout (#284).
- Connect() panics on concurrent schema update (#278).
- Wrong Ttr setup by Queue.Cfg() (#278).
- Flaky queue/Example_connectionPool (#278).
- Flaky queue/Example_simpleQueueCustomMsgPack (#277).

## [v1.10.0] - 2022-12-31

The release improves compatibility with new Tarantool versions.

### Added

- Support iproto feature discovery (#120).
- Support errors extended information (#209).
- Support error type in MessagePack (#209).
- Support event subscription (#119).
- Support session settings (#215).
- Support pap-sha256 authorization method (Tarantool EE feature) (#243).
- Support graceful shutdown (#214).

### Fixed

- Decimal package uses a test variable DecimalPrecision instead of a
  package-level variable decimalPrecision (#233).
- Flaky test TestClientRequestObjectsWithContext (#244).
- Flaky test multi/TestDisconnectAll (#234).
- Build on macOS with Apple M1 (#260).

## [v1.9.0] - 2022-11-02

The release adds support for the latest version of the
[queue package](https://github.com/tarantool/queue) with master-replica
switching.

### Added

- Support the queue 1.2.1 (#177).
- ConnectionHandler interface for handling changes of connections in
  ConnectionPool (#178).
- Execute, ExecuteTyped and ExecuteAsync methods to ConnectionPool (#176).
- ConnectorAdapter type to use ConnectionPool as Connector interface (#176).
- An example how to use queue and connection_pool subpackages together (#176).

### Fixed

- Mode type description in the connection_pool subpackage (#208).
- Missed Role type constants in the connection_pool subpackage (#208).
- ConnectionPool does not close UnknownRole connections (#208).
- Segmentation faults in ConnectionPool requests after disconnect (#208).
- Addresses in ConnectionPool may be changed from an external code (#208).
- ConnectionPool recreates connections too often (#208).
- A connection is still opened after ConnectionPool.Close() (#208).
- Future.GetTyped() after Future.Get() does not decode response
  correctly (#213).
- Decimal package uses a test function GetNumberLength instead of a
  package-level function getNumberLength (#219).
- Datetime location after encode + decode is unequal (#217).
- Wrong interval arithmetic with timezones (#221).
- Invalid MsgPack if STREAM_ID > 127 (#224).
- queue.Take() returns an invalid task (#222).

## [v1.8.0] - 2022-08-17

The minor release with time zones and interval support for datetime.

### Added

- Optional msgpack.v5 usage (#124).
- TZ support for datetime (#163).
- Interval support for datetime (#165).

### Fixed

- Markdown of documentation for the decimal subpackage (#201).

## [v1.7.0] - 2022-08-02

This release adds a number of features. The extending of the public API has
become possible with a new way of creating requests. New types of requests are
created via chain calls. Streams, context and prepared statements support are
based on this idea.

### Added

- SSL support (#155).
- IPROTO_PUSH messages support (#67).
- Public API with request object types (#126).
- Support decimal type in msgpack (#96).
- Support datetime type in msgpack (#118).
- Prepared SQL statements (#117).
- Context support for request objects (#48).
- Streams and interactive transactions support (#101).
- `Call16` method, support build tag `go_tarantool_call_17` to choose
  default behavior for `Call` method as Call17 (#125).

### Changed

- `IPROTO_*` constants that identify requests renamed from `<Name>Request` to
  `<Name>RequestCode` (#126).

### Removed

- NewErrorFuture function (#190).

### Fixed

- Add `ExecuteAsync` and `ExecuteTyped` to common connector interface (#62).

## [v1.6.0] - 2022-06-01

This release adds a number of features. Also it significantly improves testing,
CI and documentation.

### Added

- Coveralls support (#149).
- Reusable testing workflow (integration testing with latest Tarantool) (#112).
- Simple CI based on GitHub actions (#114).
- Support UUID type in msgpack (#90).
- Go modules support (#91).
- queue-utube handling (#85).
- Master discovery (#113).
- SQL support (#62).

### Changed

- Handle everything with `go test` (#115).
- Use plain package instead of module for UUID submodule (#134).
- Reset buffer if its average use size smaller than quarter of capacity (#95).
- Update API documentation: comments and examples (#123).

### Fixed

- Fix queue tests (#107).
- Make test case consistent with comments (#105).

## [1.5] - 2019-12-29

First release.

### Fixed

- Fix infinite recursive call of `Upsert` method for `ConnectionMulti`.
- Fix index out of range panic on `dial()` to short address.
- Fix cast in `defaultLogger.Report` (#49).
- Fix race condition on extremely small request timeouts (#43).
- Fix notify for `Connected` transition.
- Fix reconnection logic and add `Opts.SkipSchema` method.
- Fix future sending.
- Fix panic on disconnect + timeout.
- Fix block on msgpack error.
- Fix ratelimit.
- Fix `timeouts` method for `Connection`.
- Fix possible race condition on extremely small request timeouts.
- Fix race condition on future channel creation.
- Fix block on forever closed connection.
- Fix race condition in `Connection`.
- Fix extra map fields.
- Fix response header parsing.
- Fix reconnect logic in `Connection`.

### Changed

- Make logger configurable.
- Report user mismatch error immediately.
- Set limit timeout by 0.9 of connection to queue request timeout.
- Update fields could be negative.
- Require `RLimitAction` to be specified if `RateLimit` is specified.
- Use newer typed msgpack interface.
- Do not start timeouts goroutine if no timeout specified.
- Clear buffers on connection close.
- Update `BenchmarkClientParallelMassive`.
- Remove array requirements for keys and opts.
- Do not allocate `Response` inplace.
- Respect timeout on request sending.
- Use `AfterFunc(fut.timeouted)` instead of `time.NewTimer()`.
- Use `_vspace`/`_vindex` for introspection.
- Method `Tuples()` always returns table for response.

### Removed

- Remove `UpsertTyped()` method (#23).

### Added

- Add methods `Future.WaitChan` and `Future.Err` (#86).
- Get node list from nodes (#81).
- Add method `deleteConnectionFromPool`.
- Add multiconnections support.
- Add `Addr` method for the connection (#64).
- Add `Delete` method for the queue.
- Implemented typed taking from queue (#55).
- Add `OverrideSchema` method for the connection.
- Add default case to default logger.
- Add license (BSD-2 clause as for Tarantool).
- Add `GetTyped` method for the connection (#40).
- Add `ConfiguredTimeout` method for the connection, change queue interface.
- Add an example for queue.
- Add `GetQueue` method for the queue.
- Add queue support.
- Add support of Unix socket address.
- Add check for prefix "tcp:".
- Add the ability to work with the Tarantool via Unix socket.
- Add note about magic way to pack tuples.
- Add notification about connection state change.
- Add workaround for tarantool/tarantool#2060 (#32).
- Add `ConnectedNow` method for the connection.
- Add IO deadline and use `net.Conn.Set(Read|Write)Deadline`.
- Add a couple of benchmarks.
- Add timeout on connection attempt.
- Add `RLimitAction` option.
- Add `Call17` method for the connection to make a call compatible with
  Tarantool 1.7.
- Add `ClientParallelMassive` benchmark.
- Add `runtime.Gosched` for decreasing `writer.flush` count.
- Add `Eval`, `EvalTyped`, `SelectTyped`, `InsertTyped`, `ReplaceTyped`,
  `DeleteRequest`, `UpdateTyped`, `UpsertTyped` methods.
- Add `UpdateTyped` method.
- Add `CallTyped` method.
- Add possibility to pass `Space` and `Index` objects into `Select` etc.
- Add custom MsgPack pack/unpack functions.
- Add support of Tarantool 1.6.8 schema format.
- Add support of Tarantool 1.6.5 schema format.
- Add schema loading.
- Add `LocalAddr` and `RemoteAddr` methods for the connection.
- Add `Upsert` method for the connection.
- Add `Eval` and `EvalAsync` methods for the connection.
- Add Tarantool error codes.
- Add auth support.
- Add auth during reconnect.
- Add auth request.

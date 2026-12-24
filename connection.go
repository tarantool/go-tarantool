// Package tarantool implements methods and structures for work with
// Tarantool instance.
package tarantool

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tarantool/go-iproto"
	"github.com/vmihailenco/msgpack/v5"
)

const requestsMap = 128
const ignoreStreamId = 0
const (
	connDisconnected = 0
	connConnected    = 1
	connShutdown     = 2
	connClosed       = 3
)

const shutdownEventKey = "box.shutdown"

type ConnEventKind int

var (
	errUnknownRequest = errors.New("the passed connected request doesn't belong " +
		"to the current connection or connection pool")
)

const (
	// Connected signals that connection is established or reestablished.
	Connected ConnEventKind = iota + 1
	// Disconnected signals that connection is broken.
	Disconnected
	// ReconnectFailed signals that attempt to reconnect has failed.
	ReconnectFailed
	// Shutdown signals that shutdown callback is processing.
	Shutdown
	// Closed signals that either reconnect attempts exhausted, or explicit
	// Close is called.
	Closed
)

// ConnEvent is sent throw Notify channel specified in Opts.
type ConnEvent struct {
	Conn *Connection
	Kind ConnEventKind
	When time.Time
	// Err is the reason of a Disconnected or Closed event: for example, a
	// network error or a ClientError with CodeConnectionClosed for an
	// explicit Close. It is nil for other events.
	Err error
}

// A raw watch event.
type connWatchEvent struct {
	key   string
	value any
}

// connectionInfo is published as a unit and never modified after publication.
type connectionInfo struct {
	addr     net.Addr
	greeting Greeting
	protocol ProtocolInfo
}

var epoch = time.Now()

// Connection is a handle with a single connection to a Tarantool instance.
//
// It is created and configured with Connect function, and could not be
// reconfigured later.
//
// Connection could be in three possible states:
//
// - In "Connected" state it sends queries to Tarantool.
//
// - In "Disconnected" state it rejects queries with ClientError{Code:
// ErrConnectionNotReady}
//
// - In "Shutdown" state it rejects queries with ClientError{Code:
// ErrConnectionShutdown}. The state indicates that a graceful shutdown
// in progress. The connection waits for all active requests to
// complete.
//
// - In "Closed" state it rejects queries with ClientError{Code:
// ErrConnectionClosed}. Connection could become "Closed" when
// Connection.Close() method called, or when Tarantool disconnected and
// Reconnect pause is not specified or MaxReconnects is specified and
// MaxReconnect reconnect attempts already performed.
//
// You may perform data manipulation operation by calling its methods:
// Call*, Insert*, Replace*, Update*, Upsert*, Call*, Eval*.
//
// In any method that accepts space you my pass either space number or space
// name (in this case it will be looked up in schema). Same is true for index.
//
// ATTENTION: tuple, key, ops and args arguments for any method should be
// and array or should serialize to msgpack array.
//
// ATTENTION: result argument for *Typed methods should deserialize from
// msgpack array, cause Tarantool always returns result as an array.
// For all space related methods Tarantool always returns array of arrays
// (array of tuples for space related methods).
// For EvalRequest and CallRequest Tarantool always returns array, but does not
// forces array of arrays.
//
// If connected to Tarantool 2.10 or newer, connection supports server graceful
// shutdown. In this case, server will wait until all client requests will be
// finished and client disconnects before going down (server also may go down
// by timeout). Client reconnect will happen if connection options enable
// reconnect. Beware that graceful shutdown event initialization is asynchronous.
//
// More on graceful shutdown:
// https://www.tarantool.io/en/doc/latest/dev_guide/internals/iproto/graceful_shutdown/
type Connection struct {
	info   atomic.Pointer[connectionInfo]
	dialer Dialer
	c      Conn
	mutex  sync.Mutex
	cond   *sync.Cond
	// schemaResolver contains a SchemaResolver implementation.
	schemaResolver SchemaResolver
	// requestId contains the last request ID for requests with nil context.
	requestId uint32
	// contextRequestId contains the last request ID for requests with context.
	contextRequestId uint32
	// Greeting contains the greeting message sent by Tarantool on the most
	// recent connection. A reconnect replaces the pointer with a greeting of
	// the new connection, the pointed-to value is never modified in place.
	//
	// Deprecated: reading the field concurrently with a reconnect is a data
	// race, because the connection has no way to synchronize a plain field
	// access. Use ServerGreeting() instead.
	Greeting *Greeting

	shard      []connShard
	dirtyShard chan uint32

	control chan struct{}
	rlimit  chan struct{}
	opts    Opts
	state   uint32

	lastStreamId atomic.Uint64

	// watchMap is a map of key -> chan watchState.
	watchMap sync.Map

	// shutdownWatcher is the "box.shutdown" event watcher.
	shutdownWatcher Watcher
	// requestCnt is a counter of active requests.
	requestCnt atomic.Int64

	// alloc is an allocator for response buffers.
	alloc Allocator
	// logger is a structured logger for the connection.
	logger *slog.Logger
}

var _ = Connector(&Connection{}) // Check compatibility with connector interface.

// futureList is a singly linked list of pending futures, threaded through the
// future.next field. The list is guarded by the owning shard's rmut.
//
// A future must be fully unlinked from the list BEFORE it is finished
// (setResponse/setError/finish). Finishing a future hands its ownership to the
// caller, which is then free to Release() it into futurePool, from where a
// concurrent Do() may immediately pick it up and link it into another list.
// Writing fut.next after that point corrupts the list the future has been
// reused in: the new request is silently dropped from the connection's
// tracking, so its response is never matched back and its caller blocks
// forever. See popFirst, clear and findFuture(fetch=true) for the correct
// ordering, and the note on future.finalize.
type futureList struct {
	first *future
	last  **future
}

// popFirst unlinks the head of the list and returns it, or nil if the list is
// empty. The returned future is fully detached (its next field is nil), so the
// caller may finish it without racing with a Release() of the same object.
func (list *futureList) popFirst() *future {
	fut := list.first
	if fut == nil {
		return nil
	}
	list.first = fut.next
	if fut.next == nil {
		list.last = &list.first
	} else {
		fut.next = nil
	}
	return fut
}

func (list *futureList) findFuture(reqid uint32, fetch bool) *future {
	root := &list.first
	for {
		fut := *root
		if fut == nil {
			return nil
		}
		if fut.requestId == reqid {
			if fetch {
				*root = fut.next
				if fut.next == nil {
					list.last = root
				} else {
					fut.next = nil
				}
			}
			return fut
		}
		root = &fut.next
	}
}

func (list *futureList) addFuture(fut *future) {
	*list.last = fut
	list.last = &fut.next
}

// clear finishes every pending future with the given error and empties the
// list. Each future is unlinked before it is finished, see the futureList
// documentation.
func (list *futureList) clear(err error, conn *Connection) {
	for {
		fut := list.popFirst()
		if fut == nil {
			return
		}
		rlimited := fut.takeRateLimit()
		fut.setError(err)
		conn.markDone(rlimited)
	}
}

type connShard struct {
	rmut            sync.Mutex
	requests        [requestsMap]futureList
	requestsWithCtx [requestsMap]futureList
	bufmut          sync.Mutex
	buf             smallWBuf
	enc             *msgpack.Encoder
}

// RLimitAction is an enumeration type for an action to do when a rate limit
// is reached.
type RLimitAction int

const (
	// RLimitDrop immediately aborts the request.
	RLimitDrop RLimitAction = iota
	// RLimitWait waits during timeout period for some request to be answered.
	// If no request answered during timeout period, this request is aborted.
	// If no timeout period is set, it will wait forever.
	RLimitWait

	// Watch acknowledgements and unsubscriptions do not expect replies.
	// They must make progress even when all request slots are occupied.
	rLimitBypass
)

// Opts is a way to configure Connection.
type Opts struct {
	// Timeout for response to a particular request. The timeout is reset when
	// push messages are received. If Timeout is zero, any request can be
	// blocked infinitely.
	// Also used to setup net.TCPConn.Set(Read|Write)Deadline.
	//
	// Pay attention, when using contexts with request objects,
	// the timeout option for Connection does not affect the lifetime
	// of the request. For those purposes use context.WithTimeout() as
	// the root context.
	Timeout time.Duration
	// Timeout between reconnect attempts. If Reconnect is zero, no
	// reconnect attempts will be made.
	// If specified, then when Tarantool is not reachable or disconnected,
	// new connect attempt is performed after pause.
	// By default, no reconnection attempts are performed,
	// so once disconnected, connection becomes Closed.
	Reconnect time.Duration
	// Maximum number of reconnect failures; after that we give it up to
	// on. If MaxReconnects is zero, the client will try to reconnect
	// endlessly.
	// After MaxReconnects attempts Connection becomes closed.
	MaxReconnects uint
	// RateLimit limits number of 'in-fly' request, i.e. already put into
	// requests queue, but not yet answered by server or timeouted.
	// It is disabled by default.
	// See RLimitAction for possible actions when RateLimit.reached.
	RateLimit uint
	// RLimitAction tells what to do when RateLimit is reached.
	// It is required if RateLimit is specified.
	RLimitAction RLimitAction
	// Concurrency is amount of separate mutexes for request
	// queues and buffers inside of connection.
	// It is rounded up to nearest power of 2.
	// By default it is runtime.GOMAXPROCS(-1) * 4
	Concurrency uint32
	// SkipSchema disables schema loading. Without disabling schema loading,
	// there is no way to create Connection for currently not accessible Tarantool.
	SkipSchema bool
	// Notify is a channel which receives notifications about Connection status
	// changes.
	Notify chan<- ConnEvent
	// Handle is user specified value, that could be retrivied with
	// Handle() method.
	Handle any
	// Logger is a structured logger for the connection. If nil, logs are
	// discarded. If non-nil, the logger is automatically wrapped with
	// WithGroup("tarantool") to namespace library attributes.
	Logger *slog.Logger
	// Allocator is used to allocate and deallocate response buffers.
	// If nil, default Go allocation is used.
	Allocator Allocator
}

// Connect creates and configures a new Connection.
func Connect(ctx context.Context, dialer Dialer, opts Opts) (conn *Connection, err error) {
	conn = &Connection{
		dialer:           dialer,
		requestId:        0,
		contextRequestId: 1,
		Greeting:         &Greeting{},
		control:          make(chan struct{}),
		opts:             opts,
	}
	maxprocs := uint32(runtime.GOMAXPROCS(-1))
	if conn.opts.Concurrency == 0 || conn.opts.Concurrency > maxprocs*128 {
		conn.opts.Concurrency = maxprocs * 4
	}
	if c := conn.opts.Concurrency; c&(c-1) != 0 {
		for i := uint(1); i < 32; i *= 2 {
			c |= c >> i
		}
		conn.opts.Concurrency = c + 1
	}
	conn.dirtyShard = make(chan uint32, conn.opts.Concurrency*2)
	conn.shard = make([]connShard, conn.opts.Concurrency)
	for i := range conn.shard {
		shard := &conn.shard[i]
		requestsLists := []*[requestsMap]futureList{&shard.requests, &shard.requestsWithCtx}
		for _, requests := range requestsLists {
			for j := range requests {
				requests[j].last = &requests[j].first
			}
		}
	}

	if conn.opts.RateLimit > 0 {
		conn.rlimit = make(chan struct{}, conn.opts.RateLimit)
		if conn.opts.RLimitAction != RLimitDrop && conn.opts.RLimitAction != RLimitWait {
			return nil, errors.New("RLimitAction should be specified to RLimitDone nor RLimitWait")
		}
	}

	if opts.Logger == nil {
		conn.logger = slog.New(slog.DiscardHandler)
	} else {
		conn.logger = opts.Logger.WithGroup("tarantool")
	}

	if conn.opts.Allocator != nil {
		conn.alloc = conn.opts.Allocator
	}

	conn.cond = sync.NewCond(&conn.mutex)

	// The reader and writer may fail as soon as dial starts them. Keep
	// reconnect from closing the connection until Connected is sent.
	conn.mutex.Lock()
	if conn.opts.Reconnect > 0 {
		err = conn.runReconnects(ctx)
	} else {
		err = conn.connect(ctx)
	}
	conn.mutex.Unlock()
	if err != nil {
		return nil, err
	}

	go conn.pinger()
	if conn.opts.Timeout > 0 {
		go conn.timeouts()
	}

	// TODO: reload schema after reconnect.
	if !conn.opts.SkipSchema {
		schema, err := GetSchema(conn)
		if err != nil {
			conn.mutex.Lock()
			defer conn.mutex.Unlock()
			_ = conn.closeConnection(err, true)
			return nil, err
		}
		conn.SetSchema(schema)
	}

	return conn, err
}

// ConnectedNow reports if connection is established at the moment.
func (conn *Connection) ConnectedNow() bool {
	return atomic.LoadUint32(&conn.state) == connConnected
}

// ClosedNow reports if connection is closed by user or after reconnect.
func (conn *Connection) ClosedNow() bool {
	return atomic.LoadUint32(&conn.state) == connClosed
}

// InFlight returns the number of requests that are sent through the
// connection and are not completed yet: no response, cancellation or
// timeout has happened for them. Asynchronous requests, such as the
// IPROTO_WATCH and IPROTO_UNWATCH requests of watchers, are completed as
// soon as they are queued for sending, so active watchers and server
// events are not counted.
func (conn *Connection) InFlight() int64 {
	return conn.requestCnt.Load()
}

// Close closes Connection.
// After this method called, there is no way to reopen this Connection.
func (conn *Connection) Close() error {
	err := newClientError(CodeConnectionClosed, "connection closed by client", nil)
	conn.mutex.Lock()
	defer conn.mutex.Unlock()
	return conn.closeConnection(err, true)
}

// CloseGraceful closes Connection gracefully. It waits for all requests to
// complete.
// After this method called, there is no way to reopen this Connection.
func (conn *Connection) CloseGraceful() error {
	return conn.shutdown(true)
}

// Addr returns a configured address of Tarantool socket.
//
// The address is updated on every (re)connect, so the returned value refers
// to the last established connection. The call is lock-free: it never
// waits for an ongoing reconnect to complete.
func (conn *Connection) Addr() net.Addr {
	if info := conn.info.Load(); info != nil {
		return info.addr
	}
	return nil
}

func (conn *Connection) addrString() string {
	if addr := conn.Addr(); addr != nil {
		return addr.String()
	}
	return ""
}

// Handle returns a user-specified handle from Opts.
func (conn *Connection) Handle() any {
	return conn.opts.Handle
}

func (conn *Connection) cancelFuture(fut *future, err error) {
	if fut = conn.fetchFuture(fut.requestId); fut != nil {
		rlimited := fut.takeRateLimit()
		fut.setError(err)
		conn.markDone(rlimited)
	}
}

func (conn *Connection) dial(ctx context.Context) error {
	opts := conn.opts

	var c Conn
	c, err := conn.dialer.Dial(ctx, DialOpts{
		IoTimeout: opts.Timeout,
	})
	if err != nil {
		return err
	}

	// The stored protocol info owns its Features: the dialer may reuse the
	// slice on the next dial.
	info := c.ProtocolInfo().Clone()

	if conn.schemaResolver == nil {
		namesSupported := isFeatureInSlice(iproto.IPROTO_FEATURE_SPACE_AND_INDEX_NAMES,
			info.Features)

		conn.schemaResolver = &noSchemaResolver{
			SpaceAndIndexNamesSupported: namesSupported,
		}
	}

	// Watchers.
	conn.watchMap.Range(func(key, value any) bool {
		st := value.(chan watchState)
		state := <-st
		if state.unready != nil {
			st <- state
			return true
		}

		req := newWatchRequest(key.(string))
		if err = writeRequest(ctx, c, req); err != nil {
			st <- state
			return false
		}
		state.ack = true

		st <- state
		return true
	})

	if err != nil {
		_ = c.Close()
		return fmt.Errorf("unable to register watch: %w", err)
	}

	addr := c.Addr()
	greeting := c.Greeting()
	metadata := &connectionInfo{addr: addr, greeting: greeting, protocol: info}

	conn.lockShards()
	conn.c = c
	// Keep the writable legacy field separate from the immutable snapshot.
	conn.Greeting = &greeting
	conn.info.Store(metadata)
	atomic.StoreUint32(&conn.state, connConnected)
	conn.cond.Broadcast()
	conn.unlockShards()
	go conn.writer(c, c)
	go conn.reader(c, c)

	if conn.shutdownWatcher == nil &&
		isFeatureInSlice(iproto.IPROTO_FEATURE_WATCHERS, info.Features) {
		conn.registerShutdownWatcher()
	}

	return nil
}

// The socket is already published. A failed subscription only disables
// graceful shutdown until the next reconnect, which retries registration.
func (conn *Connection) registerShutdownWatcher() {
	watcher, err := conn.newWatcherImpl(shutdownEventKey, shutdownEventCallback, true)
	if err != nil {
		conn.logger.Warn(LogMsgShutdownWatcherFailed,
			slog.Any(LogKeyError, err),
			slog.String(LogKeyAddress, conn.addrString()),
		)
		return
	}
	conn.shutdownWatcher = watcher
}

func pack(h *smallWBuf, enc *msgpack.Encoder, reqid uint32,
	req Request, streamId uint64, res SchemaResolver) error {
	const uint32Code = 0xce
	const uint64Code = 0xcf
	const streamBytesLenUint64 = 10
	const streamBytesLenUint32 = 6
	const threadBytesLenUint32 = 6

	hl := h.Len()

	var headerBytesLen = 0
	var headerBytes [streamBytesLenUint64 + threadBytesLenUint32]byte
	hMapLen := byte(0x82) // 2 element map.

	if streamId != ignoreStreamId {
		hMapLen++

		headerBytes[0] = byte(iproto.IPROTO_STREAM_ID)
		if streamId > math.MaxUint32 {
			headerBytesLen = streamBytesLenUint64
			headerBytes[1] = uint64Code
			binary.BigEndian.PutUint64(headerBytes[2:], streamId)
		} else {
			headerBytesLen = streamBytesLenUint32
			headerBytes[1] = uint32Code
			binary.BigEndian.PutUint32(headerBytes[2:], uint32(streamId))
		}
	}

	if thread, threadExist := req.Thread(); threadExist {
		hMapLen++

		headerBytes[headerBytesLen] = byte(iproto.IPROTO_THREAD_ID)
		headerBytes[headerBytesLen+1] = uint32Code
		binary.BigEndian.PutUint32(headerBytes[headerBytesLen+2:], thread)
		headerBytesLen += threadBytesLenUint32
	}

	hBytes := append([]byte{
		uint32Code, 0, 0, 0, 0, // Length.
		hMapLen,
		byte(iproto.IPROTO_REQUEST_TYPE), byte(req.Type()), // Request type.
		byte(iproto.IPROTO_SYNC), uint32Code,
		byte(reqid >> 24), byte(reqid >> 16),
		byte(reqid >> 8), byte(reqid),
	}, headerBytes[:headerBytesLen]...)

	if _, err := h.Write(hBytes); err != nil {
		return err
	}

	if err := req.Body(res, enc); err != nil {
		return err
	}

	l := uint32(h.Len() - 5 - hl)
	h.b[hl+1] = byte(l >> 24)
	h.b[hl+2] = byte(l >> 16)
	h.b[hl+3] = byte(l >> 8)
	h.b[hl+4] = byte(l)

	return nil
}

func (conn *Connection) connect(ctx context.Context) error {
	var err error
	if conn.c == nil && conn.state == connDisconnected {
		if err = conn.dial(ctx); err == nil {
			conn.notify(Connected)
			return nil
		}
	}
	if conn.state == connClosed {
		err = newClientError(CodeConnectionClosed, "using closed connection", nil)
	}
	return err
}

func (conn *Connection) closeConnection(neterr error, forever bool) error {
	conn.lockShards()
	defer conn.unlockShards()
	if forever {
		if conn.state != connClosed {
			close(conn.control)
			atomic.StoreUint32(&conn.state, connClosed)
			conn.cond.Broadcast()
			// Free the resources.
			if conn.shutdownWatcher != nil {
				go conn.shutdownWatcher.Unregister()
				conn.shutdownWatcher = nil
			}
			conn.notifyErr(Closed, neterr)
		}
	} else {
		atomic.StoreUint32(&conn.state, connDisconnected)
		conn.cond.Broadcast()
		conn.notifyErr(Disconnected, neterr)
	}
	var err error
	if conn.c != nil {
		err = conn.c.Close()
		conn.c = nil
	}
	for i := range conn.shard {
		conn.shard[i].buf.Reset()
		requestsLists := []*[requestsMap]futureList{
			&conn.shard[i].requests,
			&conn.shard[i].requestsWithCtx,
		}
		for _, requests := range requestsLists {
			for pos := range requests {
				requests[pos].clear(neterr, conn)
			}
		}
	}
	return err
}

func (conn *Connection) getDialTimeout() time.Duration {
	dialTimeout := conn.opts.Reconnect / 2
	if dialTimeout == 0 {
		dialTimeout = 500 * time.Millisecond
	} else if dialTimeout > 5*time.Second {
		dialTimeout = 5 * time.Second
	}
	return dialTimeout
}

func (conn *Connection) runReconnects(ctx context.Context) error {
	dialTimeout := conn.getDialTimeout()
	var reconnects uint
	var err error

	t := time.NewTicker(conn.opts.Reconnect)
	defer t.Stop()
	for conn.opts.MaxReconnects == 0 || reconnects <= conn.opts.MaxReconnects {
		localCtx, cancel := context.WithTimeout(ctx, dialTimeout)
		err = conn.connect(localCtx)
		cancel()

		if err != nil {
			// The error will most likely be the one that Dialer
			// returns to us due to the context being cancelled.
			// Although this is not guaranteed. For example,
			// if the dialer may throw another error before checking
			// the context, and the context has already been
			// canceled. Or the context was not canceled after
			// the error was thrown, but before the context was
			// checked here.
			if ctx.Err() != nil {
				return err
			}
			if errors.Is(err, ErrConnectionClosed) {
				return err
			}
		} else {
			return nil
		}

		conn.logger.Warn(LogMsgReconnectFailed,
			slog.Uint64(LogKeyAttempt, uint64(reconnects)),
			slog.Uint64(LogKeyMaxAttempts, uint64(conn.opts.MaxReconnects)),
			slog.Any(LogKeyError, err),
			slog.String(LogKeyAddress, conn.addrString()),
		)
		conn.notify(ReconnectFailed)
		reconnects++
		conn.mutex.Unlock()

		select {
		case <-ctx.Done():
			// Since the context is cancelled, we don't need to do anything.
			// Conn.connect() will return the correct error.
		case <-t.C:
		}

		conn.mutex.Lock()
	}

	conn.logger.Warn(LogMsgLastReconnectFailed,
		slog.Any(LogKeyError, err),
		slog.String(LogKeyAddress, conn.addrString()),
	)
	// mark connection as closed to avoid reopening by another goroutine
	return newClientError(CodeConnectionClosed, "last reconnect failed", nil)
}

func (conn *Connection) reconnectImpl(neterr error, c Conn) {
	if conn.opts.Reconnect > 0 {
		if c == conn.c {
			_ = conn.closeConnection(neterr, false)
			if err := conn.runReconnects(context.Background()); err != nil {
				_ = conn.closeConnection(err, true)
			}
		}
	} else {
		_ = conn.closeConnection(neterr, true)
	}
}

func (conn *Connection) reconnect(neterr error, c Conn) {
	conn.mutex.Lock()
	defer conn.mutex.Unlock()
	conn.reconnectImpl(neterr, c)
	conn.cond.Broadcast()
}

func (conn *Connection) lockShards() {
	for i := range conn.shard {
		conn.shard[i].rmut.Lock()
		conn.shard[i].bufmut.Lock()
	}
}

func (conn *Connection) unlockShards() {
	for i := range conn.shard {
		conn.shard[i].rmut.Unlock()
		conn.shard[i].bufmut.Unlock()
	}
}

func (conn *Connection) pinger() {
	to := conn.opts.Timeout
	if to == 0 {
		to = 3 * time.Second
	}
	t := time.NewTicker(to / 3)
	defer t.Stop()
	for {
		select {
		case <-conn.control:
			return
		case <-t.C:
		}
		conn.Do(NewPingRequest())
	}
}

func (conn *Connection) notify(kind ConnEventKind) {
	conn.notifyErr(kind, nil)
}

func (conn *Connection) notifyErr(kind ConnEventKind, err error) {
	if conn.opts.Notify != nil {
		select {
		case conn.opts.Notify <- ConnEvent{Kind: kind, Conn: conn, When: time.Now(), Err: err}:
		default:
		}
	}
}

func (conn *Connection) writer(w writeFlusher, c Conn) {
	var shardn uint32
	var packet smallWBuf
	for atomic.LoadUint32(&conn.state) != connClosed {
		select {
		case shardn = <-conn.dirtyShard:
		default:
			runtime.Gosched()
			if len(conn.dirtyShard) == 0 {
				if err := w.Flush(); err != nil {
					conn.reconnect(newClientError(
						CodeIoError,
						"failed to flush data to the connection",
						err,
					), c)
					return
				}
			}
			select {
			case shardn = <-conn.dirtyShard:
			case <-conn.control:
				return
			}
		}
		shard := &conn.shard[shardn]
		shard.bufmut.Lock()
		if conn.c != c {
			conn.dirtyShard <- shardn
			shard.bufmut.Unlock()
			return
		}
		packet, shard.buf = shard.buf, packet
		shard.bufmut.Unlock()
		if packet.Len() == 0 {
			continue
		}
		if _, err := w.Write(packet.b); err != nil {
			conn.reconnect(newClientError(
				CodeIoError,
				"failed to write data to the connection",
				err,
			), c)
			return
		}
		packet.Reset()
	}
}

func readWatchEvent(reader io.Reader) (connWatchEvent, error) {
	keyExist := false
	event := connWatchEvent{}

	d := getDecoder(reader)
	defer putDecoder(d)

	l, err := d.DecodeMapLen()
	if err != nil {
		return event, err
	}

	for ; l > 0; l-- {
		cd, err := d.DecodeInt()
		if err != nil {
			return event, err
		}

		switch iproto.Key(cd) {
		case iproto.IPROTO_EVENT_KEY:
			if event.key, err = d.DecodeString(); err != nil {
				return event, err
			}
			keyExist = true
		case iproto.IPROTO_EVENT_DATA:
			if event.value, err = d.DecodeInterface(); err != nil {
				return event, err
			}
		default:
			if err = d.Skip(); err != nil {
				return event, err
			}
		}
	}

	if !keyExist {
		return event, errors.New("watch event does not have a key")
	}

	return event, nil
}

func (conn *Connection) reader(r io.Reader, c Conn) {
	events := make(chan connWatchEvent, 1024)
	defer close(events)

	go conn.eventer(events)

	type resp struct {
		header Header
		buf    smallBuf
	}

	resps := make(chan resp, 1024)
	defer close(resps)

	go func() {
		var r resp

		for r = range resps {
			fut := conn.fetchFuture(r.header.RequestId)
			if fut == nil {
				r.buf.Release()
				conn.logger.Warn(LogMsgUnexpectedRequestId,
					slog.Uint64(LogKeyRequestId, uint64(r.header.RequestId)),
					slog.String(LogKeyAddress, conn.addrString()),
				)
				continue
			}

			rlimited := fut.takeRateLimit()
			if err := fut.setResponse(r.header, &r.buf); err != nil {
				r.buf.Release()
				fut.setError(fmt.Errorf("failed to set response: %w", err))
			}
			conn.markDone(rlimited)
		}
	}()

	buf := smallBuf{}

	// lenbuf and dec must not be shared between reader goroutines: a
	// writer-initiated reconnect starts a new reader while the old one may
	// still be draining data buffered by the previous connection, so two
	// readers can be alive at the same time.
	var lenbuf [packetLengthBytes]byte
	dec := msgpack.NewDecoder(&smallBuf{})

	for atomic.LoadUint32(&conn.state) != connClosed {
		var err error

		buf, err = read(r, lenbuf[:], conn.alloc)

		if err != nil {
			conn.reconnect(newClientError(
				CodeIoError,
				"failed to read data from the connection",
				err,
			), c)
			return
		}

		header, code, err := decodeHeader(dec, &buf)

		if err != nil {
			buf.Release()
			conn.reconnect(newClientError(
				CodeProtocolError,
				"failed to decode IPROTO header",
				err,
			), c)
			return
		}

		switch code {
		case iproto.IPROTO_EVENT:
			if event, err := readWatchEvent(&buf); err == nil {
				events <- event
			} else {
				wrapped := newClientError(
					CodeProtocolError,
					"failed to decode IPROTO_EVENT",
					err,
				)
				conn.logger.Warn(LogMsgWatchEventReadFailed,
					slog.Any(LogKeyError, wrapped),
				)
			}
			buf.Release()
		case iproto.IPROTO_CHUNK:
			buf.Release()
			conn.logger.Warn(LogMsgPushUnsupported,
				slog.Uint64(LogKeyRequestId, uint64(header.RequestId)),
			)
		default:
			resps <- resp{header: header, buf: buf}
		}
	}
}

// eventer goroutine gets watch events and updates values for watchers.
func (conn *Connection) eventer(events <-chan connWatchEvent) {
	for event := range events {
		if value, ok := conn.watchMap.Load(event.key); ok {
			st := value.(chan watchState)
			state := <-st
			state.value = event.value
			if state.version == math.MaxUint {
				state.version = initWatchEventVersion + 1
			} else {
				state.version += 1
			}
			state.ack = false
			if state.changed != nil {
				close(state.changed)
				state.changed = nil
			}
			st <- state
		}
		// It is possible to get IPROTO_EVENT after we already send
		// IPROTO_UNWATCH due to processing on a Tarantool side or slow
		// read from the network, so it looks like an expected behavior.
	}
}

// newFuture creates a future for the request and, unless the request has to be
// refused right away, adds it to the request list of its shard.
//
// The linked return value reports whether the future was added to a list. Only
// a linked future is completed by somebody else later (by a response, by a
// context watchdog or by futureList.clear()), and only for such a future
// conn.markDone() is eventually called. A future that was not linked is
// already finished here and nobody else knows about it, so the caller is
// responsible for its accounting.
func (conn *Connection) newFuture(req Request, action RLimitAction) (fut *future, linked bool) {
	ctx := req.Ctx()
	fut = newFuture(req)

	rlimited := false
	if conn.rlimit != nil && action == RLimitDrop {
		select {
		case conn.rlimit <- struct{}{}:
			rlimited = true
			fut.rlimit.Store(rlimitHeld)
		default:
			fut.err = newClientError(
				CodeRateLimited,
				"request is rate limited on client",
				nil,
			)
			fut.finish()
			return fut, false
		}
	}

	// refuse finishes the future with err and gives the rate limit token
	// taken above back. markDone(), which is the only other place that
	// drains conn.rlimit, is never called for a future that was not added
	// to a request list, so a token kept here would be lost forever.
	refuse := func(err error) (*future, bool) {
		fut.setError(err)
		if rlimited {
			<-conn.rlimit
		}
		return fut, false
	}

	fut.requestId = conn.nextRequestId(ctx != nil)
	shardn := fut.requestId & (conn.opts.Concurrency - 1)
	shard := &conn.shard[shardn]
	shard.rmut.Lock()
	switch atomic.LoadUint32(&conn.state) {
	case connClosed:
		shard.rmut.Unlock()
		return refuse(newClientError(CodeConnectionClosed, "using closed connection", nil))
	case connDisconnected:
		shard.rmut.Unlock()
		return refuse(newClientError(CodeConnectionNotReady,
			"client connection is not ready", nil))
	case connShutdown:
		shard.rmut.Unlock()
		return refuse(newClientError(CodeConnectionShutdown,
			"server shutdown in progress", nil))
	}
	pos := (fut.requestId / conn.opts.Concurrency) & (requestsMap - 1)
	if ctx != nil {
		select {
		case <-ctx.Done():
			shard.rmut.Unlock()
			return refuse(fmt.Errorf("context is done (request ID %d): %w",
				fut.requestId, context.Cause(ctx)))
		default:
		}
		shard.requestsWithCtx[pos].addFuture(fut)
	} else {
		shard.requests[pos].addFuture(fut)
		if conn.opts.Timeout > 0 {
			fut.timeout = time.Since(epoch) + conn.opts.Timeout
		}
	}
	shard.rmut.Unlock()
	if conn.rlimit != nil && action == RLimitWait {
		select {
		case conn.rlimit <- struct{}{}:
			conn.holdRateLimit(fut)
		default:
			runtime.Gosched()
			var done <-chan struct{}
			if ctx != nil {
				done = ctx.Done()
			}
			select {
			case <-done:
				// send checks the context and unlinks the future before packing.
			case conn.rlimit <- struct{}{}:
				conn.holdRateLimit(fut)
			case <-fut.WaitChan():
				if fut.err == nil {
					panic("fut.done is closed, but err is nil")
				}
			}
		}
	}
	return fut, true
}

// holdRateLimit passes the rate limit token that the sender has just taken
// to the linked future. If the future has been completed meanwhile, nobody
// gives the token back for it, so it is given back here.
func (conn *Connection) holdRateLimit(fut *future) {
	if !fut.rlimit.CompareAndSwap(rlimitNone, rlimitHeld) {
		<-conn.rlimit
	}
}

func (conn *Connection) startContextWatchdog(ctx context.Context, fut *future) {
	// We need to save it before start a gorouitine to avoid use released
	// future object.
	waitChan := fut.WaitChan()
	reqId := fut.requestId

	go conn.contextWatchdog(ctx, waitChan, reqId)
}

// contextWatchdog removes a future from the internal queue if the context
// is "done" before the response is come.
func (conn *Connection) contextWatchdog(ctx context.Context, ch <-chan struct{}, reqId uint32) {
	select {
	case <-ch:
		return
	case <-ctx.Done():
		if fut := conn.fetchFuture(reqId); fut != nil {
			err := fmt.Errorf("context is done (request ID %d): %w", reqId, context.Cause(ctx))
			rlimited := fut.takeRateLimit()
			fut.setError(err)
			conn.markDone(rlimited)
		}
	}
}

func (conn *Connection) incrementRequestCnt() {
	conn.requestCnt.Add(1)
}

func (conn *Connection) decrementRequestCnt() {
	if conn.requestCnt.Add(-1) == 0 {
		conn.cond.Broadcast()
	}
}

func (conn *Connection) send(req Request, streamId uint64, action RLimitAction) *future {
	conn.incrementRequestCnt()

	fut, linked := conn.newFuture(req, action)

	// A future that was not linked into a request list is already finished
	// and nobody else will call markDone() for it, so the counter has to be
	// decremented here. A linked future may be finished too, because a
	// reconnect can complete it with futureList.clear() right after it was
	// added to a list, but then clear() has already called markDone() for
	// it, and decrementing again would drive the counter below zero and
	// break the drain loop of CloseGraceful().
	if !linked {
		conn.decrementRequestCnt()
		return fut
	}

	if ctx := req.Ctx(); ctx != nil {
		select {
		case <-ctx.Done():
			conn.cancelFuture(fut, fmt.Errorf("context is done (request ID %d): %w",
				fut.requestId, context.Cause(ctx)))
			return fut
		default:
		}
		conn.startContextWatchdog(ctx, fut)
	}
	conn.putFuture(fut, req, streamId)

	return fut
}

func (conn *Connection) putFuture(fut *future, req Request, streamId uint64) {
	shardn := fut.requestId & (conn.opts.Concurrency - 1)
	shard := &conn.shard[shardn]
	shard.bufmut.Lock()

	if fut.isFinished() {
		shard.bufmut.Unlock()
		return
	}

	firstWritten := shard.buf.Len() == 0
	if shard.buf.Cap() == 0 {
		shard.buf.b = make([]byte, 0, 128)
		shard.enc = msgpack.NewEncoder(&shard.buf)
	}
	blen := shard.buf.Len()
	reqid := fut.requestId
	if err := pack(&shard.buf, shard.enc, reqid, req, streamId, conn.schemaResolver); err != nil {
		shard.buf.Trunc(blen)
		shard.bufmut.Unlock()
		if f := conn.fetchFuture(reqid); f == fut {
			rlimited := fut.takeRateLimit()
			fut.setError(err)
			conn.markDone(rlimited)
		} else if f != nil {
			/* in theory, it is possible. In practice, you have
			 * to have race condition that lasts hours */
			panic("Unknown future")
		} else {
			// The future was removed from the queue and completed by
			// somebody else (a reconnect, a timeout or a context
			// watchdog), so the request never reached the server and
			// that error is the one the caller gets. The packing
			// error cannot replace it: the future is already
			// finished, and setError() on a finished future does
			// nothing.
			fut.wait()
			if fut.err == nil {
				panic("Future removed from queue without error")
			}
		}
		return
	}
	shard.bufmut.Unlock()

	if firstWritten {
		conn.dirtyShard <- shardn
	}

	if req.Async() {
		if fut = conn.fetchFuture(reqid); fut != nil {
			header := Header{
				RequestId: reqid,
				Error:     ErrorNo,
			}
			rlimited := fut.takeRateLimit()
			_ = fut.setResponse(header, nil)
			conn.markDone(rlimited)
		}
	}
}

// markDone accounts for a completed request that was linked into a request
// list. rlimited is the result of future.takeRateLimit.
func (conn *Connection) markDone(rlimited bool) {
	if rlimited {
		<-conn.rlimit
	}
	conn.decrementRequestCnt()
}

func (conn *Connection) fetchFuture(reqid uint32) (fut *future) {
	shard := &conn.shard[reqid&(conn.opts.Concurrency-1)]
	shard.rmut.Lock()
	fut = conn.getFutureImp(reqid, true)
	shard.rmut.Unlock()
	return fut
}

func (conn *Connection) getFutureImp(reqid uint32, fetch bool) *future {
	shard := &conn.shard[reqid&(conn.opts.Concurrency-1)]
	pos := (reqid / conn.opts.Concurrency) & (requestsMap - 1)
	// futures with even requests id belong to requests list with nil context
	if reqid%2 == 0 {
		return shard.requests[pos].findFuture(reqid, fetch)
	} else {
		return shard.requestsWithCtx[pos].findFuture(reqid, fetch)
	}
}

func (conn *Connection) timeouts() {
	timeout := conn.opts.Timeout
	t := time.NewTimer(timeout)
	for {
		var nowepoch time.Duration
		select {
		case <-conn.control:
			t.Stop()
			return
		case <-t.C:
		}
		minNext := time.Since(epoch) + timeout
		for i := range conn.shard {
			nowepoch = time.Since(epoch)
			shard := &conn.shard[i]
			for pos := range shard.requests {
				shard.rmut.Lock()
				pair := &shard.requests[pos]
				for pair.first != nil && pair.first.timeout < nowepoch {
					shard.bufmut.Lock()
					// popFirst detaches the future before it is
					// finished below, see futureList docs.
					fut := pair.popFirst()
					rlimited := fut.takeRateLimit()
					fut.setError(newClientError(
						CodeTimeouted,
						fmt.Sprintf("client timeout for request %d", fut.requestId),
						nil,
					))
					conn.markDone(rlimited)
					shard.bufmut.Unlock()
				}
				if pair.first != nil && pair.first.timeout < minNext {
					minNext = pair.first.timeout
				}
				shard.rmut.Unlock()
			}
		}
		nowepoch = time.Since(epoch)
		if nowepoch+time.Microsecond < minNext {
			t.Reset(minNext - nowepoch)
		} else {
			t.Reset(time.Microsecond)
		}
	}
}

// read reads a response from the reader and allocates a buffer using the
// allocator. If alloc is nil, a regular Go allocation is used.
// The returned buffer could be released using Release.
func read(r io.Reader, lenbuf []byte, alloc Allocator) (smallBuf, error) {
	var length uint64

	if _, err := io.ReadFull(r, lenbuf); err != nil {
		return smallBuf{}, fmt.Errorf("failed to read response length: %w", err)
	}

	if lenbuf[0] != 0xce {
		return smallBuf{}, errors.New("wrong response header")
	}

	length = (uint64(lenbuf[1]) << 24) +
		(uint64(lenbuf[2]) << 16) +
		(uint64(lenbuf[3]) << 8) +
		uint64(lenbuf[4])

	switch {
	case length == 0:
		return smallBuf{}, errors.New("response should not be 0 length")
	case length > math.MaxUint32:
		return smallBuf{}, errors.New("response is too big")
	}

	buf := createBuf(alloc, int(length))
	if _, err := io.ReadFull(r, buf.b); err != nil {
		buf.Release()

		return smallBuf{}, fmt.Errorf("failed to read response: %w", err)
	}

	return buf, nil
}

func (conn *Connection) nextRequestId(context bool) (requestId uint32) {
	if context {
		return atomic.AddUint32(&conn.contextRequestId, 2)
	} else {
		return atomic.AddUint32(&conn.requestId, 2)
	}
}

// Do performs a request asynchronously on the connection.
//
// An error is returned if the request was formed incorrectly, or failed to
// create the future.
func (conn *Connection) Do(req Request) Future {
	if connectedReq, ok := req.(ConnectedRequest); ok {
		if connectedReq.Conn() != conn {
			fut := NewFutureWithErr(req, errUnknownRequest)
			return fut
		}
	}
	return conn.send(req, ignoreStreamId, conn.opts.RLimitAction)
}

// ConfiguredTimeout returns a timeout from connection config.
func (conn *Connection) ConfiguredTimeout() time.Duration {
	return conn.opts.Timeout
}

// SetSchema sets Schema for the connection.
func (conn *Connection) SetSchema(s Schema) {
	sCopy := s.copy()

	// The feature is read under the mutex that a reconnect holds, so it
	// belongs to the server the resolver is installed for.
	conn.mutex.Lock()
	defer conn.mutex.Unlock()
	spaceAndIndexNamesSupported :=
		isFeatureInSlice(iproto.IPROTO_FEATURE_SPACE_AND_INDEX_NAMES,
			conn.protocolInfo().Features)
	conn.lockShards()
	defer conn.unlockShards()

	conn.schemaResolver = &loadedSchemaResolver{
		Schema:                      sCopy,
		SpaceAndIndexNamesSupported: spaceAndIndexNamesSupported,
	}
}

// NewPrepared passes a sql statement to Tarantool for preparation synchronously.
func (conn *Connection) NewPrepared(expr string) (*Prepared, error) {
	req := NewPrepareRequest(expr)
	resp, err := conn.Do(req).GetResponse()
	if err != nil {
		return nil, err
	}
	return NewPreparedFromResponse(conn, resp)
}

// NewStream creates new Stream object for connection.
//
// Since v. 2.10.0, Tarantool supports streams and interactive transactions over them.
// To use interactive transactions, memtx_use_mvcc_engine box option should be set to true.
//
// Since 1.7.0.
func (conn *Connection) NewStream() (*Stream, error) {
	next := conn.lastStreamId.Add(1)
	return &Stream{
		id:   next,
		conn: conn,
	}, nil
}

// watchState is the current state of the watcher. See the idea at p. 70, 105:
// https://drive.google.com/file/d/1nPdvhB0PutEJzdCq5ms6UI58dp50fcAN/view
type watchState struct {
	// value is a current value.
	value any
	// version is a current version of the value.
	version uint
	// ack true if the acknowledge is already sent.
	ack bool
	// cnt is a count of active watchers for the key.
	cnt int
	// changed is a channel for broadcast the value changes.
	changed chan struct{}
	// unready channel exists if a state is not ready to work (subscription
	// or unsubscription in progress).
	unready chan struct{}
}

// initWatchEventVersion is an initial version until no events from Tarantool.
const initWatchEventVersion uint = 0

// connWatcher is an internal implementation of the Watcher interface.
type connWatcher struct {
	unregister sync.Once
	// done is closed when the watcher is unregistered, but the watcher
	// goroutine is not yet finished.
	done chan struct{}
	// finished is closed when the watcher is unregistered and the watcher
	// goroutine is finished.
	finished chan struct{}
}

// Unregister unregisters the connection watcher.
func (w *connWatcher) Unregister() {
	w.unregister.Do(func() {
		close(w.done)
	})
	<-w.finished
}

// subscribeWatchChannel returns an existing one or a new watch state channel
// for the key. It also increases a counter of active watchers for the channel.
// During dial, waiting for a slot or another subscriber can deadlock: the
// reader needs conn.mutex to fail pending requests and free their slots.
func subscribeWatchChannel(conn *Connection, key string, duringDial bool) (chan watchState, error) {
	var st chan watchState

	for st == nil {
		if val, ok := conn.watchMap.Load(key); !ok {
			st = make(chan watchState, 1)
			state := watchState{
				value:   nil,
				version: initWatchEventVersion,
				ack:     false,
				cnt:     0,
				changed: nil,
				unready: make(chan struct{}),
			}
			st <- state

			if val, loaded := conn.watchMap.LoadOrStore(key, st); !loaded {
				action := conn.opts.RLimitAction
				if duringDial {
					action = RLimitDrop
				} else if d, ok := conn.dialer.(interface{ BypassWatchRateLimit() bool }); ok &&
					d.BypassWatchRateLimit() {
					action = rLimitBypass
				}
				fut := conn.send(newWatchRequest(key), ignoreStreamId, action)
				if _, err := fut.Get(); err != nil {
					conn.watchMap.Delete(key)
					close(state.unready)
					return nil, err
				}
				// It is a successful subsctiption to a watch events by itself.
				state = <-st
				state.cnt = 1
				close(state.unready)
				state.unready = nil
				st <- state
				continue
			} else {
				close(state.unready)
				close(st)
				st = val.(chan watchState)
			}
		} else {
			st = val.(chan watchState)
		}

		// It is an existing channel created outside. It may be in the
		// unready state.
		state := <-st
		if state.unready == nil {
			state.cnt += 1
		}
		st <- state

		if state.unready != nil {
			if duringDial {
				return nil, errors.New("watch subscription change in progress")
			}
			// Wait for an update and retry.
			<-state.unready
			st = nil
		}
	}

	return st, nil
}

func isFeatureInSlice(expected iproto.Feature, actualSlice []iproto.Feature) bool {
	return slices.Contains(actualSlice, expected)
}

// NewWatcher creates a new Watcher object for the connection.
//
// Server must support IPROTO_FEATURE_WATCHERS to use watchers.
//
// After watcher creation, the watcher callback is invoked for the first time.
// In this case, the callback is triggered whether or not the key has already
// been broadcast. All subsequent invocations are triggered with
// box.broadcast() called on the remote host. If a watcher is subscribed for a
// key that has not been broadcast yet, the callback is triggered only once,
// after the registration of the watcher.
//
// The watcher callbacks are always invoked in a separate goroutine. A watcher
// callback is never executed in parallel with itself, but they can be executed
// in parallel to other watchers.
//
// If the key is updated while the watcher callback is running, the callback
// will be invoked again with the latest value as soon as it returns.
//
// Watchers survive reconnection. All registered watchers are automatically
// resubscribed when the connection is reestablished.
//
// Keep in mind that garbage collection of a watcher handle doesn’t lead to the
// watcher’s destruction. In this case, the watcher remains registered. You
// need to call Unregister() directly.
//
// Unregister() guarantees that there will be no the watcher's callback calls
// after it, but Unregister() call from the callback leads to a deadlock.
//
// See:
// https://www.tarantool.io/en/doc/latest/reference/reference_lua/box_events/#box-watchers
//
// Since 1.10.0.
func (conn *Connection) NewWatcher(key string, callback WatchCallback) (Watcher, error) {
	// We need to check the feature because the IPROTO_WATCH request is
	// asynchronous. We do not expect any response from a Tarantool instance
	// That's why we can't just check the Tarantool response for an unsupported
	// request error.
	if !isFeatureInSlice(iproto.IPROTO_FEATURE_WATCHERS,
		conn.protocolInfo().Features) {
		err := fmt.Errorf("the feature %s must be supported by connection "+
			"to create a watcher", iproto.IPROTO_FEATURE_WATCHERS)
		return nil, err
	}

	return conn.newWatcherImpl(key, callback, false)
}

func (conn *Connection) newWatcherImpl(key string, callback WatchCallback,
	duringDial bool) (Watcher, error) {
	st, err := subscribeWatchChannel(conn, key, duringDial)
	if err != nil {
		return nil, err
	}

	// Start the watcher goroutine.
	done := make(chan struct{})
	finished := make(chan struct{})

	go func() {
		version := initWatchEventVersion
		for {
			state := <-st
			if state.changed == nil {
				state.changed = make(chan struct{})
			}
			st <- state

			if state.version != version {
				callback(WatchEvent{
					Conn:  conn,
					Key:   key,
					Value: state.value,
				})
				version = state.version

				// Do we need to acknowledge the notification?
				state = <-st
				sendAck := !state.ack && version == state.version
				if sendAck {
					state.ack = true
				}
				st <- state

				if sendAck {
					// We expect a reconnect and re-subscribe if it fails to
					// send the watch request. So it looks ok do not check a
					// result. But we need to make sure that the re-watch
					// request will not be finished by a small per-request
					// timeout.
					req := newWatchRequest(key).Context(context.Background())
					_, _ = conn.send(req, ignoreStreamId, rLimitBypass).Get()
				}
			}

			select {
			case <-done:
				state := <-st
				state.cnt -= 1
				if state.cnt == 0 {
					state.unready = make(chan struct{})
				}
				st <- state

				if state.cnt == 0 {
					// The last one sends IPROTO_UNWATCH.
					if !conn.ClosedNow() {
						// conn.ClosedNow() check is a workaround for calling
						// Unregister from connectionClose().
						//
						// We need to make sure that the unwatch request will
						// not be finished by a small per-request timeout to
						// avoid lost of the request.
						req := newUnwatchRequest(key).Context(context.Background())
						_, _ = conn.send(req, ignoreStreamId, rLimitBypass).Get()
					}
					conn.watchMap.Delete(key)
					close(state.unready)
				}

				close(finished)
				return
			case <-state.changed:
			}
		}
	}()

	return &connWatcher{
		done:     done,
		finished: finished,
	}, nil
}

// ProtocolInfo returns protocol version and protocol features
// supported by connected Tarantool server. Beware that values might be
// outdated if connection is in a disconnected state.
//
// Since 2.0.0.
func (conn *Connection) ProtocolInfo() ProtocolInfo {
	return conn.protocolInfo().Clone()
}

// protocolInfo returns the protocol info of the most recent connection. The
// returned value shares the Features slice with the stored one, so callers
// must not modify it. Use ProtocolInfo() to hand the info to a user.
func (conn *Connection) protocolInfo() ProtocolInfo {
	if info := conn.info.Load(); info != nil {
		return info.protocol
	}
	return ProtocolInfo{}
}

// ServerGreeting returns the greeting message sent by Tarantool on the most
// recent connection. Beware that the value might be outdated if the connection
// is in a disconnected state.
//
// Unlike the Greeting field, the call is safe to use concurrently with a
// reconnect.
//
// Since 3.1.0.
func (conn *Connection) ServerGreeting() Greeting {
	if info := conn.info.Load(); info != nil {
		return info.greeting
	}
	return Greeting{}
}

func shutdownEventCallback(event WatchEvent) {
	// Receives "true" on server shutdown.
	// See https://www.tarantool.io/en/doc/latest/dev_guide/internals/iproto/graceful_shutdown/
	// step 2.
	val, ok := event.Value.(bool)
	if ok && val {
		go func() {
			_ = event.Conn.shutdown(false)
		}()
	}
}

func (conn *Connection) shutdown(forever bool) error {
	// Forbid state changes.
	conn.mutex.Lock()
	defer conn.mutex.Unlock()

	if !atomic.CompareAndSwapUint32(&conn.state, connConnected, connShutdown) {
		if forever {
			err := newClientError(CodeConnectionClosed, "connection closed by client", nil)
			return conn.closeConnection(err, true)
		}
		return nil
	}

	if forever {
		// We don't want to reconnect any more.
		conn.opts.Reconnect = 0
		conn.opts.MaxReconnects = 0
	}

	conn.cond.Broadcast()
	conn.notify(Shutdown)

	c := conn.c
	for {
		if (atomic.LoadUint32(&conn.state) != connShutdown) || (c != conn.c) {
			return nil
		}
		if conn.requestCnt.Load() == 0 {
			break
		}
		// Use cond var on conn.mutex since request execution may
		// call reconnect(). It is ok if state changes as part of
		// reconnect since Tarantool server won't allow to reconnect
		// in the middle of shutting down.
		conn.cond.Wait()
	}

	if forever {
		err := newClientError(CodeConnectionClosed, "connection closed by client", nil)
		return conn.closeConnection(err, true)
	} else {
		// Start to reconnect based on common rules, same as in net.box.
		// Reconnect also closes the connection: server waits until all
		// subscribed connections are terminated.
		// See https://www.tarantool.io/en/doc/latest/dev_guide/internals/iproto/graceful_shutdown/
		// step 3.
		conn.reconnectImpl(newClientError(
			CodeConnectionClosed,
			"connection closed after server shutdown",
			nil,
		), conn.c)
		return nil
	}
}

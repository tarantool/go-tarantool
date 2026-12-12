package tarantool_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/test_helpers"
)

type mockErrorDialer struct {
	err error
}

func (m mockErrorDialer) Dial(ctx context.Context,
	opts tarantool.DialOpts) (tarantool.Conn, error) {
	return nil, m.err
}

func TestDialer_Dial_error(t *testing.T) {
	const errMsg = "any msg"
	dialer := mockErrorDialer{
		err: errors.New(errMsg),
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	conn, err := tarantool.Connect(ctx, dialer, tarantool.Opts{})
	assert.Nil(t, conn)
	assert.ErrorContains(t, err, errMsg)
}

type mockPassedDialer struct {
	ctx  context.Context
	opts tarantool.DialOpts
}

func (m *mockPassedDialer) Dial(ctx context.Context,
	opts tarantool.DialOpts) (tarantool.Conn, error) {
	m.opts = opts
	if ctx != m.ctx {
		return nil, errors.New("wrong context")
	}
	return nil, errors.New("does not matter")
}

func TestDialer_Dial_passedOpts(t *testing.T) {
	dialer := &mockPassedDialer{}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	dialer.ctx = ctx

	dialOpts := tarantool.DialOpts{
		IoTimeout: opts.Timeout,
	}

	conn, err := tarantool.Connect(ctx, dialer, tarantool.Opts{
		Timeout: opts.Timeout,
	})

	assert.Nil(t, conn)
	require.Error(t, err)
	assert.NotEqual(t, "wrong context", err.Error())
	assert.Equal(t, dialOpts, dialer.opts)
}

type mockIoConn struct {
	addr net.Addr
	// Addr calls count.
	addrCnt int
	// Sends an event on Read()/Write()/Flush().
	read, written chan struct{}
	// Read()/Write() buffers.
	readbuf, writebuf bytes.Buffer
	// Calls readWg/writeWg.Wait() in Read()/Flush().
	readWg, writeWg sync.WaitGroup
	// wgDoneOnClose call Done() on the wait groups on Close().
	wgDoneOnClose bool
	// How many times to wait before a wg.Wait() call.
	readWgDelay, writeWgDelay int
	// Write()/Read()/Flush()/Close() calls count.
	writeCnt, readCnt, flushCnt, closeCnt int
	// Greeting()/ProtocolInfo() calls count.
	greetingCnt, infoCnt int
	// Value for Greeting().
	greeting   tarantool.Greeting
	onGreeting func()
	// Value for ProtocolInfo().
	info tarantool.ProtocolInfo
	// Sleeps for flushWait and returns flushErr in Flush().
	flushWait time.Duration
	flushErr  error
}

func (m *mockIoConn) Read(b []byte) (int, error) {
	m.readCnt++
	if m.readWgDelay == 0 {
		m.readWg.Wait()
	}
	m.readWgDelay--

	ret, err := m.readbuf.Read(b)

	if ret != 0 && m.read != nil {
		m.read <- struct{}{}
	}

	return ret, err
}

func (m *mockIoConn) Write(b []byte) (int, error) {
	m.writeCnt++
	if m.writeWgDelay == 0 {
		m.writeWg.Wait()
	}
	m.writeWgDelay--

	ret, err := m.writebuf.Write(b)

	if m.written != nil {
		m.written <- struct{}{}
	}

	return ret, err
}

func (m *mockIoConn) Flush() error {
	m.flushCnt++
	if m.flushWait != 0 {
		time.Sleep(m.flushWait)
	}
	return m.flushErr
}

func (m *mockIoConn) Close() error {
	if m.wgDoneOnClose {
		m.readWg.Done()
		m.writeWg.Done()
		m.wgDoneOnClose = false
	}

	m.closeCnt++
	return nil
}

func (m *mockIoConn) Greeting() tarantool.Greeting {
	m.greetingCnt++
	if m.onGreeting != nil {
		m.onGreeting()
	}
	return m.greeting
}

func (m *mockIoConn) ProtocolInfo() tarantool.ProtocolInfo {
	m.infoCnt++
	return m.info
}

func (m *mockIoConn) Addr() net.Addr {
	m.addrCnt++
	return m.addr
}

type mockIoDialer struct {
	init func(conn *mockIoConn)
	conn *mockIoConn
}

func newMockIoConn() *mockIoConn {
	conn := new(mockIoConn)
	conn.readWg.Add(1)
	conn.writeWg.Add(1)
	conn.wgDoneOnClose = true
	return conn
}

func (m *mockIoDialer) Dial(ctx context.Context, opts tarantool.DialOpts) (tarantool.Conn, error) {
	m.conn = newMockIoConn()
	if m.init != nil {
		m.init(m.conn)
	}
	return m.conn, nil
}

func dialIo(t *testing.T,
	init func(conn *mockIoConn)) (*tarantool.Connection, mockIoDialer) {
	t.Helper()

	dialer := mockIoDialer{
		init: init,
	}
	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	conn, err := tarantool.Connect(ctx, &dialer,
		tarantool.Opts{
			Timeout:    1000 * time.Second, // Avoid pings.
			SkipSchema: true,
		})
	require.NoError(t, err)
	require.NotNil(t, conn)

	return conn, dialer
}

// closingConn is a connection that completed the handshake with watchers
// support and is closed by the server after delay.
type closingConn struct {
	mockIoConn

	delay time.Duration
}

func (c *closingConn) Read([]byte) (int, error) {
	time.Sleep(c.delay)
	return 0, errors.New("closed by the server")
}

func (c *closingConn) Write(b []byte) (int, error) { return len(b), nil }

func (c *closingConn) Close() error { return nil }

func (c *closingConn) ProtocolInfo() tarantool.ProtocolInfo {
	return tarantool.ProtocolInfo{
		Version:  6,
		Features: []iproto.Feature{iproto.IPROTO_FEATURE_WATCHERS},
	}
}

type closingDialer struct {
	delay time.Duration
}

func (d closingDialer) Dial(context.Context, tarantool.DialOpts) (tarantool.Conn, error) {
	return &closingConn{delay: d.delay}, nil
}

// TestConnect_ClosedRightAfterHandshake closes the connection while Connect
// subscribes to the shutdown event. The reader must not announce Closed
// before Connect announces Connected.
func TestConnect_ClosedRightAfterHandshake(t *testing.T) {
	for i := range 500 {
		notify := make(chan tarantool.ConnEvent, 16)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		dialer := closingDialer{delay: time.Duration(i%200) * time.Microsecond}
		conn, err := tarantool.Connect(ctx, dialer, tarantool.Opts{
			SkipSchema: true,
			Notify:     notify,
		})
		cancel()

		require.NoError(t, err)
		for _, want := range []tarantool.ConnEventKind{tarantool.Connected, tarantool.Closed} {
			select {
			case event := <-notify:
				assert.Equal(t, want, event.Kind)
			case <-time.After(time.Second):
				_ = conn.Close()
				t.Fatalf("missing connection event %d", want)
			}
		}
		require.NoError(t, conn.Close())
	}
}

func TestConn_Close(t *testing.T) {
	conn, dialer := dialIo(t, nil)
	_ = conn.Close()

	assert.Equal(t, 1, dialer.conn.closeCnt)
}

type stubAddr struct {
	str string
}

func (a stubAddr) String() string {
	return a.str
}

func (a stubAddr) Network() string {
	return "stub"
}

func TestConn_Addr(t *testing.T) {
	const addr = "any"
	conn, dialer := dialIo(t, func(conn *mockIoConn) {
		conn.addr = stubAddr{str: addr}
	})
	defer func() {
		_ = conn.Close()
	}()

	assert.Equal(t, addr, conn.Addr().String())
	assert.Equal(t, 1, dialer.conn.addrCnt)
}

// TestConn_Addr_race_on_reconnect verifies that Connection.Addr() is safe to
// call concurrently with background reconnects. Before the fix, Addr()
// read conn.addr without synchronization while dial() wrote it during
// reconnects, causing a data race detectable only with the -race flag.
func TestConn_Addr_race_on_reconnect(t *testing.T) {
	var dialCount atomic.Uint32
	dialer := mockIoDialer{
		init: func(conn *mockIoConn) {
			n := dialCount.Add(1)
			addr := "addr1"
			if n%2 == 0 {
				addr = "addr2"
			}
			conn.addr = stubAddr{str: addr}
			// Skip waitgroup blocking so Read() returns io.EOF immediately,
			// triggering a reconnect on every new connection.
			conn.readWgDelay = 100000
			conn.writeWgDelay = 100000
			conn.wgDoneOnClose = false
		},
	}

	conn, err := tarantool.Connect(t.Context(), &dialer, tarantool.Opts{
		Timeout:       1000 * time.Second,
		Reconnect:     1 * time.Millisecond,
		MaxReconnects: 0, // Infinite.
		SkipSchema:    true,
	})
	require.NoError(t, err)
	require.NotNil(t, conn)
	defer func() { _ = conn.Close() }()

	// Concurrently call Addr() while reconnects update the address in the
	// background.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = conn.Addr()
			}
		}
	}()

	time.Sleep(50 * time.Millisecond)

	close(stop)
	wg.Wait()
	_ = conn.Close()

	assert.Greater(t, dialCount.Load(), uint32(1),
		"expected at least one reconnect to trigger dial()")
	s := conn.Addr().String()
	assert.Contains(t, []string{"addr1", "addr2"}, s)
}

// TestConn_Addr_doesNotBlockOnDial verifies that Connection.Addr() answers
// while a reconnect is dialing. Connection.reconnect() holds conn.mutex for
// the whole attempt, so an Addr() that takes that mutex waits for the dial to
// finish - up to the dial timeout on every attempt, which is what a logging or
// metrics call hits during an outage. The address is published through an
// atomic instead, so the read never touches the lock.
func TestConn_Addr_doesNotBlockOnDial(t *testing.T) {
	// Larger than the number of Read()/Write() calls the first connection
	// can make, so that neither ever blocks on its wait group and Read()
	// reports io.EOF at once.
	const noWgWait = 1 << 30

	var dialCount atomic.Uint32
	parked := make(chan struct{})
	release := make(chan struct{})

	dialer := mockIoDialer{
		init: func(conn *mockIoConn) {
			switch dialCount.Add(1) {
			case 1:
				// This connection breaks immediately, which starts
				// exactly one reconnect.
				conn.addr = stubAddr{str: "addr1"}
				conn.greeting.Version = "first"
				conn.info.Version = 1
				conn.readWgDelay = noWgWait
				conn.writeWgDelay = noWgWait
				conn.wgDoneOnClose = false
			case 2:
				// The new address is available but the greeting isn't.
				// Readers must still see the previous socket's metadata.
				conn.addr = stubAddr{str: "addr2"}
				conn.greeting.Version = "second"
				conn.info.Version = 2
				conn.onGreeting = func() {
					close(parked)
					<-release
				}
			}
		},
	}

	conn, err := tarantool.Connect(t.Context(), &dialer, tarantool.Opts{
		Timeout:       1000 * time.Second, // Avoid pings.
		Reconnect:     1 * time.Millisecond,
		MaxReconnects: 0, // Infinite.
		SkipSchema:    true,
	})
	require.NoError(t, err)
	require.NotNil(t, conn)

	// Close() takes conn.mutex as well, so the dial has to be released
	// first - including when the assertion below fails the test.
	releaseOnce := sync.OnceFunc(func() { close(release) })
	defer func() {
		releaseOnce()
		_ = conn.Close()
	}()

	select {
	case <-parked:
	case <-time.After(5 * time.Second):
		t.Fatal("the second dial did not start")
	}

	type metadata struct {
		addr     string
		greeting string
		protocol tarantool.ProtocolVersion
	}
	result := make(chan metadata, 1)
	go func() {
		result <- metadata{
			addr:     conn.Addr().String(),
			greeting: conn.ServerGreeting().Version,
			protocol: conn.ProtocolInfo().Version,
		}
	}()

	select {
	case got := <-result:
		assert.Equal(t, metadata{addr: "addr1", greeting: "first", protocol: 1}, got)
	case <-time.After(time.Second):
		t.Fatal("metadata access blocked while a dial was in progress")
	}

	releaseOnce()
	require.Eventually(t, conn.ConnectedNow, time.Second, time.Millisecond)
	assert.Equal(t, "addr2", conn.Addr().String())
	assert.Equal(t, "second", conn.ServerGreeting().Version)
	assert.Equal(t, tarantool.ProtocolVersion(2), conn.ProtocolInfo().Version)
	assert.Equal(t, uint32(2), dialCount.Load())
}

func TestConn_Greeting(t *testing.T) {
	greeting := tarantool.Greeting{
		Version: "any",
		Salt:    "salt",
	}
	conn, dialer := dialIo(t, func(conn *mockIoConn) {
		conn.greeting = greeting
	})
	defer func() {
		_ = conn.Close()
	}()

	assert.Equal(t, &greeting, conn.Greeting)
	assert.Equal(t, greeting, conn.ServerGreeting())
	assert.Equal(t, 1, dialer.conn.greetingCnt)

	// The deprecated field is a copy: a change to it does not change what
	// ServerGreeting returns.
	conn.Greeting.Version = "changed"
	assert.Equal(t, greeting, conn.ServerGreeting())
}

func TestConn_ProtocolInfo(t *testing.T) {
	info := tarantool.ProtocolInfo{
		Auth:    tarantool.ChapSha1Auth,
		Version: 33,
		Features: []iproto.Feature{
			iproto.IPROTO_FEATURE_ERROR_EXTENSION,
		},
	}
	conn, dialer := dialIo(t, func(conn *mockIoConn) {
		conn.info = info
	})
	defer func() {
		_ = conn.Close()
	}()

	assert.Equal(t, info, conn.ProtocolInfo())
	assert.Equal(t, 1, dialer.conn.infoCnt)
}

// TestConn_ProtocolInfo_race_on_reconnect verifies that ProtocolInfo() and
// ServerGreeting() are safe to call concurrently with background reconnects.
// Before the fix, dial() overwrote conn.serverProtocolInfo and the fields of
// conn.Greeting on every reconnect, while the readers accessed both without
// any synchronization. ProtocolInfo.Features is a slice, so a reader could
// even observe a torn slice header.
func TestConn_ProtocolInfo_race_on_reconnect(t *testing.T) {
	var dialCount atomic.Uint32
	dialer := mockIoDialer{
		init: func(conn *mockIoConn) {
			n := dialCount.Add(1)
			features := []iproto.Feature{iproto.IPROTO_FEATURE_STREAMS}
			if n%2 == 0 {
				features = []iproto.Feature{
					iproto.IPROTO_FEATURE_ERROR_EXTENSION,
					iproto.IPROTO_FEATURE_TRANSACTIONS,
				}
			}
			conn.info = tarantool.ProtocolInfo{
				Auth:     tarantool.ChapSha1Auth,
				Version:  tarantool.ProtocolVersion(n),
				Features: features,
			}
			conn.greeting = tarantool.Greeting{
				Version: fmt.Sprintf("version-%d", n),
				Salt:    fmt.Sprintf("salt-%d", n),
			}
			// Skip waitgroup blocking so Read() returns io.EOF immediately,
			// triggering a reconnect on every new connection.
			conn.readWgDelay = 100000
			conn.writeWgDelay = 100000
			conn.wgDoneOnClose = false
		},
	}

	conn, err := tarantool.Connect(t.Context(), &dialer, tarantool.Opts{
		Timeout:       1000 * time.Second,
		Reconnect:     1 * time.Millisecond,
		MaxReconnects: 0, // Infinite.
		SkipSchema:    true,
	})
	require.NoError(t, err)
	require.NotNil(t, conn)
	defer func() { _ = conn.Close() }()

	// Concurrently read the server protocol info and the greeting while
	// reconnects publish new ones in the background.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				// Clone() inside ProtocolInfo() reads both the slice
				// header and its elements.
				_ = conn.ProtocolInfo()
				_ = conn.ServerGreeting()
			}
		}
	}()

	time.Sleep(50 * time.Millisecond)

	close(stop)
	wg.Wait()
	_ = conn.Close()

	assert.Greater(t, dialCount.Load(), uint32(1),
		"expected at least one reconnect to trigger dial()")

	info := conn.ProtocolInfo()
	assert.Equal(t, tarantool.ChapSha1Auth, info.Auth)
	assert.NotZero(t, info.Version)
	// A dial publishes the features as a whole, so a partially updated
	// value must never be observable.
	if info.Version%2 == 0 {
		assert.Equal(t, []iproto.Feature{
			iproto.IPROTO_FEATURE_ERROR_EXTENSION,
			iproto.IPROTO_FEATURE_TRANSACTIONS,
		}, info.Features)
	} else {
		assert.Equal(t, []iproto.Feature{iproto.IPROTO_FEATURE_STREAMS},
			info.Features)
	}

	greeting := conn.ServerGreeting()
	assert.Equal(t, fmt.Sprintf("version-%d", info.Version), greeting.Version)
	assert.Equal(t, fmt.Sprintf("salt-%d", info.Version), greeting.Salt)
}

func TestConn_ReadWrite(t *testing.T) {
	conn, dialer := dialIo(t, func(conn *mockIoConn) {
		conn.read = make(chan struct{})
		conn.written = make(chan struct{})
		conn.writeWgDelay = 1
		conn.readWgDelay = 2
		conn.readbuf.Write([]byte{
			0xce, 0x00, 0x00, 0x00, 0x0a, // Length.
			0x82, // Header map.
			0x00, 0x00,
			0x01, 0xce, 0x00, 0x00, 0x00, 0x02,
			0x80, // Body map.
		})
		conn.wgDoneOnClose = false
	})
	defer func() {
		dialer.conn.writeWg.Done()
		_ = conn.Close()
	}()

	fut := conn.Do(tarantool.NewPingRequest())

	<-dialer.conn.written
	dialer.conn.written = nil

	<-dialer.conn.read
	<-dialer.conn.read

	assert.Equal(t, []byte{
		0xce, 0x00, 0x00, 0x00, 0xa, // Length.
		0x82, // Header map.
		0x00, 0x40,
		0x01, 0xce, 0x00, 0x00, 0x00, 0x02,
		0x80, // Empty map.
	}, dialer.conn.writebuf.Bytes())

	_, err := fut.Get()
	assert.NoError(t, err)
}

func TestConn_ContextCancel(t *testing.T) {
	dialer := tarantool.NetDialer{Address: "127.0.0.1:8080"}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})

	assert.Nil(t, conn)
	require.Error(t, err)
	assert.Containsf(t, err.Error(), "operation was canceled",
		"unexpected error, expected to contain %s, got %v",
		"operation was canceled", err)
}

func genSalt() [64]byte {
	salt := [64]byte{}
	for i := range 44 {
		salt[i] = 'a'
	}
	return salt
}

var (
	testDialUser    = "test"
	testDialPass    = "test"
	testDialVersion = [64]byte{'t', 'e', 's', 't'}

	// Salt with end zeros.
	testDialSalt = genSalt()

	idRequestExpected = []byte{
		0xce, 0x00, 0x00, 0x00, 31, // Length.
		0x82, // Header map.
		0x00, 0x49,
		0x01, 0xce, 0x00, 0x00, 0x00, 0x00,

		0x82, // Data map.
		0x54,
		0xcf, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x06, // Version.
		0x55,
		0x99,                                                 //  Fixed arrау with 9 elements.
		0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x0b, 0x0c, // Features (9 elements).
	}

	idResponseTyped = tarantool.ProtocolInfo{
		Version:  6,
		Features: []iproto.Feature{iproto.Feature(1), iproto.Feature(21)},
		Auth:     tarantool.ChapSha1Auth,
	}

	idResponse = []byte{
		0xce, 0x00, 0x00, 0x00, 37, // Length.
		0x83, // Header map.
		0x00, 0xce, 0x00, 0x00, 0x00, 0x00,
		0x01, 0xce, 0x00, 0x00, 0x00, 0x00,
		0x05, 0xce, 0x00, 0x00, 0x00, 0x61,

		0x83, // Data map.
		0x54,
		0x06, // Version.
		0x55,
		0x92, 0x01, 0x15, // Features.
		0x5b,
		0xa9, 'c', 'h', 'a', 'p', '-', 's', 'h', 'a', '1',
	}

	idResponseNotSupported = []byte{
		0xce, 0x00, 0x00, 0x00, 25, // Length.
		0x83, // Header map.
		0x00, 0xce, 0x00, 0x00, 0x80, 0x30,
		0x01, 0xce, 0x00, 0x00, 0x00, 0x00,
		0x05, 0xce, 0x00, 0x00, 0x00, 0x61,
		0x81,
		0x31,
		0xa3, 'e', 'r', 'r',
	}

	authRequestExpectedChapSha1 = []byte{
		0xce, 0x00, 0x00, 0x00, 57, // Length.
		0x82, // Header map.
		0x00, 0x07,
		0x01, 0xce, 0x00, 0x00, 0x00, 0x00,

		0x82, // Data map.
		0xce, 0x00, 0x00, 0x00, 0x23,
		0xa4, 't', 'e', 's', 't', // Login.
		0xce, 0x00, 0x00, 0x00, 0x21,
		0x92, // Tuple.
		0xa9, 'c', 'h', 'a', 'p', '-', 's', 'h', 'a', '1',

		// Scramble.
		0xb4, 0x1b, 0xd4, 0x20, 0x45, 0x73, 0x22,
		0xcf, 0xab, 0x05, 0x03, 0xf3, 0x89, 0x4b,
		0xfe, 0xc7, 0x24, 0x5a, 0xe6, 0xe8, 0x31,
	}

	authRequestExpectedPapSha256 = []byte{
		0xce, 0x00, 0x00, 0x00, 0x2a, // Length.
		0x82, // Header map.
		0x00, 0x07,
		0x01, 0xce, 0x00, 0x00, 0x00, 0x00,

		0x82, // Data map.
		0xce, 0x00, 0x00, 0x00, 0x23,
		0xa4, 't', 'e', 's', 't', // Login.
		0xce, 0x00, 0x00, 0x00, 0x21,
		0x92, // Tuple.
		0xaa, 'p', 'a', 'p', '-', 's', 'h', 'a', '2', '5', '6',
		0xa4, 't', 'e', 's', 't',
	}

	okResponse = []byte{
		0xce, 0x00, 0x00, 0x00, 19, // Length.
		0x83, // Header map.
		0x00, 0xce, 0x00, 0x00, 0x00, 0x00,
		0x01, 0xce, 0x00, 0x00, 0x00, 0x00,
		0x05, 0xce, 0x00, 0x00, 0x00, 0x61,
	}

	errResponse = []byte{0xce}
)

type testDialOpts struct {
	name                 string
	wantErr              bool
	expectedErr          string
	expectedProtocolInfo tarantool.ProtocolInfo

	// These options configure the behavior of the server.
	isErrGreeting   bool
	isErrId         bool
	isIdUnsupported bool
	isErrAuth       bool
	isEmptyAuth     bool
}

type dialServerActual struct {
	IdRequest   []byte
	AuthRequest []byte
}

func testDialAccept(opts testDialOpts, l net.Listener) chan dialServerActual {
	ch := make(chan dialServerActual, 1)

	go func() {
		client, err := l.Accept()
		if err != nil {
			return
		}
		defer func() { _ = client.Close() }()
		if opts.isErrGreeting {
			_, _ = client.Write(errResponse)
			return
		} else {
			// Write greeting.
			_, _ = client.Write(testDialVersion[:])
			_, _ = client.Write(testDialSalt[:])
		}

		// Read Id request.
		idRequestActual := make([]byte, len(idRequestExpected))
		_, _ = client.Read(idRequestActual)

		// Make Id response.
		switch {
		case opts.isErrId:
			_, _ = client.Write(errResponse)
		case opts.isIdUnsupported:
			_, _ = client.Write(idResponseNotSupported)
		default:
			_, _ = client.Write(idResponse)
		}

		// Read Auth request.
		authRequestExpected := authRequestExpectedChapSha1
		if opts.isEmptyAuth {
			authRequestExpected = []byte{}
		}
		authRequestActual := make([]byte, len(authRequestExpected))
		_, _ = client.Read(authRequestActual)

		// Make Auth response.
		if opts.isErrAuth {
			_, _ = client.Write(errResponse)
		} else {
			_, _ = client.Write(okResponse)
		}
		ch <- dialServerActual{
			IdRequest:   idRequestActual,
			AuthRequest: authRequestActual,
		}
	}()

	return ch
}

func testDialer(t *testing.T, l net.Listener, dialer tarantool.Dialer,
	opts testDialOpts) {
	t.Helper()

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	ch := testDialAccept(opts, l)
	conn, err := dialer.Dial(ctx, tarantool.DialOpts{
		IoTimeout: time.Second * 2,
	})
	if opts.wantErr {
		require.Error(t, err)
		require.Contains(t, err.Error(), opts.expectedErr)
		return
	}
	require.NoError(t, err)
	require.Equal(t, opts.expectedProtocolInfo, conn.ProtocolInfo())
	require.Equal(t, testDialVersion[:], []byte(conn.Greeting().Version))
	require.Equal(t, testDialSalt[:44], []byte(conn.Greeting().Salt))

	actual := <-ch
	require.Equal(t, idRequestExpected, actual.IdRequest)

	authRequestExpected := authRequestExpectedChapSha1
	if opts.isEmptyAuth {
		authRequestExpected = []byte{}
	}
	require.Equal(t, authRequestExpected, actual.AuthRequest)
	_ = conn.Close()
}

func TestNetDialer_Dial(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	dialer := tarantool.NetDialer{
		Address:  l.Addr().String(),
		User:     testDialUser,
		Password: testDialPass,
	}
	cases := []testDialOpts{
		{
			name:                 "all is ok",
			expectedProtocolInfo: idResponseTyped.Clone(),
		},
		{
			name:                 "id request unsupported",
			expectedProtocolInfo: tarantool.ProtocolInfo{},
			isIdUnsupported:      true,
		},
		{
			name:          "greeting response error",
			wantErr:       true,
			expectedErr:   "failed to read greeting",
			isErrGreeting: true,
		},
		{
			name:        "id response error",
			wantErr:     true,
			expectedErr: "failed to identify",
			isErrId:     true,
		},
		{
			name:        "auth response error",
			wantErr:     true,
			expectedErr: "failed to authenticate",
			isErrAuth:   true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			testDialer(t, l, dialer, tc)
		})
	}
}

func TestNetDialer_Dial_hang_connection(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()

	dialer := tarantool.NetDialer{
		Address: l.Addr().String(),
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()

	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})

	require.Nil(t, conn)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestNetDialer_Dial_requirements(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	dialer := tarantool.NetDialer{
		Address:  l.Addr().String(),
		User:     testDialUser,
		Password: testDialPass,
		RequiredProtocolInfo: tarantool.ProtocolInfo{
			Features: []iproto.Feature{42},
		},
	}
	testDialAccept(testDialOpts{}, l)
	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})
	if err == nil {
		_ = conn.Close()
	}
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid server protocol")
}

func TestFileDialer_InvalidFile(t *testing.T) {
	var d tarantool.FileDialer
	_, err := d.Dial(t.Context(), tarantool.DialOpts{})
	require.Error(t, err)
	file, err := os.Open(os.DevNull)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	d.File = file
	_, err = d.Dial(t.Context(), tarantool.DialOpts{})
	require.Error(t, err)
}

func TestFdDialer_Dial(t *testing.T) {
	if runtime.GOOS == "windows" {
		_, err := (tarantool.FdDialer{}).Dial(t.Context(), tarantool.DialOpts{})
		require.ErrorIs(t, err, errors.ErrUnsupported)
		require.ErrorContains(t, err, "FileDialer")
		return
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	addr := l.Addr().String()

	cases := []testDialOpts{
		{
			name:                 "all is ok",
			expectedProtocolInfo: idResponseTyped.Clone(),
			isEmptyAuth:          true,
		},
		{
			name:                 "id request unsupported",
			expectedProtocolInfo: tarantool.ProtocolInfo{},
			isIdUnsupported:      true,
			isEmptyAuth:          true,
		},
		{
			name:          "greeting response error",
			wantErr:       true,
			expectedErr:   "failed to read greeting",
			isErrGreeting: true,
		},
		{
			name:        "id response error",
			wantErr:     true,
			expectedErr: "failed to identify",
			isErrId:     true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sock, err := net.Dial("tcp", addr)
			require.NoError(t, err)
			defer func() { _ = sock.Close() }()

			f, err := sock.(*net.TCPConn).File()
			require.NoError(t, err)
			defer func() { _ = f.Close() }()

			dialer := tarantool.FdDialer{
				Fd: f.Fd(),
			}
			testDialer(t, l, dialer, tc)
		})
	}
}

// Each dial must borrow the socket without taking ownership of the caller's
// descriptor, even when the previous dial's temporary file is collected.
func TestFdDialer_Redial(t *testing.T) {
	if runtime.GOOS == "windows" || runtime.GOOS == "wasip1" {
		t.Skip("raw descriptors cannot be borrowed on this platform")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	sock, err := net.Dial("tcp", l.Addr().String())
	require.NoError(t, err)
	defer func() { _ = sock.Close() }()
	peer, err := l.Accept()
	require.NoError(t, err)
	defer func() { _ = peer.Close() }()
	f, err := sock.(*net.TCPConn).File()
	require.NoError(t, err)
	defer func() { _ = f.Close() }()

	dialer := tarantool.FdDialer{Fd: f.Fd()}
	for range 2 {
		runtime.GC()
		runtime.GC()
		_, err = peer.Write(testDialVersion[:])
		require.NoError(t, err)
		_, err = peer.Write(testDialSalt[:])
		require.NoError(t, err)
		_, err = peer.Write(idResponse)
		require.NoError(t, err)
		conn, err := dialer.Dial(t.Context(), tarantool.DialOpts{IoTimeout: time.Second})
		require.NoError(t, err)
		require.NoError(t, conn.Close())
	}
}

func TestFdDialer_Dial_requirements(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("raw socket descriptors are unsupported on Windows")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	addr := l.Addr().String()

	sock, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	defer func() { _ = sock.Close() }()

	f, err := sock.(*net.TCPConn).File()
	require.NoError(t, err)
	defer func() { _ = f.Close() }()

	dialer := tarantool.FdDialer{
		Fd: f.Fd(),
		RequiredProtocolInfo: tarantool.ProtocolInfo{
			Features: []iproto.Feature{42},
		},
	}

	testDialAccept(testDialOpts{}, l)
	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()

	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})
	if err == nil {
		_ = conn.Close()
	}
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid server protocol")
}

func TestAuthDialer_Dial_DialerError(t *testing.T) {
	dialer := tarantool.AuthDialer{
		Dialer: mockErrorDialer{
			err: fmt.Errorf("some error"),
		},
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()

	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})
	if conn != nil {
		_ = conn.Close()
	}

	require.Error(t, err)
	require.EqualError(t, err, "some error")
}

func TestAuthDialer_Dial_NoSalt(t *testing.T) {
	dialer := tarantool.AuthDialer{
		Dialer: &mockIoDialer{
			init: func(conn *mockIoConn) {
				conn.greeting = tarantool.Greeting{
					Salt: "",
				}
			},
		},
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})

	require.Error(t, err)
	require.ErrorContains(t, err, "an invalid connection without salt")
	if conn != nil {
		_ = conn.Close()
		assert.Fail(t, "connection is not nil")
	}
}

func TestConn_AuthDialer_hang_connection(t *testing.T) {
	salt := fmt.Sprintf("%s", testDialSalt)
	salt = base64.StdEncoding.EncodeToString([]byte(salt))
	mock := &mockIoDialer{
		init: func(conn *mockIoConn) {
			conn.greeting.Salt = salt
			conn.readWgDelay = 0
			conn.writeWgDelay = 0
		},
	}
	dialer := tarantool.AuthDialer{
		Dialer:   mock,
		Username: "test",
		Password: "test",
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()

	conn, err := tarantool.Connect(ctx, &dialer,
		tarantool.Opts{
			Timeout:    1000 * time.Second, // Avoid pings.
			SkipSchema: true,
		})

	require.Nil(t, conn)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, mock.conn.writeCnt)
	require.Equal(t, 0, mock.conn.readCnt)
	require.Greater(t, mock.conn.closeCnt, 1)
}

func TestAuthDialer_Dial(t *testing.T) {
	salt := fmt.Sprintf("%s", testDialSalt)
	salt = base64.StdEncoding.EncodeToString([]byte(salt))
	dialer := mockIoDialer{
		init: func(conn *mockIoConn) {
			conn.greeting.Salt = salt
			conn.writeWgDelay = 1
			conn.readWgDelay = 2
			conn.readbuf.Write(okResponse)
			conn.wgDoneOnClose = false
		},
	}
	defer func() {
		dialer.conn.writeWg.Done()
	}()

	authDialer := tarantool.AuthDialer{
		Dialer:   &dialer,
		Username: "test",
		Password: "test",
	}
	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	conn, err := authDialer.Dial(ctx, tarantool.DialOpts{})
	if conn != nil {
		_ = conn.Close()
	}

	require.NoError(t, err)
	assert.NotNil(t, conn)
	assert.Equal(t, authRequestExpectedChapSha1[:41], dialer.conn.writebuf.Bytes()[:41])
}

func TestAuthDialer_Dial_PapSha256Auth(t *testing.T) {
	salt := fmt.Sprintf("%s", testDialSalt)
	salt = base64.StdEncoding.EncodeToString([]byte(salt))
	dialer := mockIoDialer{
		init: func(conn *mockIoConn) {
			conn.greeting.Salt = salt
			conn.writeWgDelay = 1
			conn.readWgDelay = 2
			conn.readbuf.Write(okResponse)
			conn.wgDoneOnClose = false
		},
	}
	defer func() {
		dialer.conn.writeWg.Done()
	}()

	authDialer := tarantool.AuthDialer{
		Dialer:   &dialer,
		Username: "test",
		Password: "test",
		Auth:     tarantool.PapSha256Auth,
	}
	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	conn, err := authDialer.Dial(ctx, tarantool.DialOpts{})
	if conn != nil {
		_ = conn.Close()
	}

	require.NoError(t, err)
	assert.NotNil(t, conn)
	assert.Equal(t, authRequestExpectedPapSha256[:41], dialer.conn.writebuf.Bytes()[:41])
}

func TestProtocolDialer_Dial_DialerError(t *testing.T) {
	dialer := tarantool.ProtocolDialer{
		Dialer: mockErrorDialer{
			err: fmt.Errorf("some error"),
		},
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})
	if conn != nil {
		_ = conn.Close()
	}

	require.Error(t, err)
	require.EqualError(t, err, "some error")
}

func TestConn_ProtocolDialer_hang_connection(t *testing.T) {
	mock := &mockIoDialer{
		init: func(conn *mockIoConn) {
			conn.info = tarantool.ProtocolInfo{Version: 1}
			conn.readWgDelay = 0
			conn.writeWgDelay = 0
		},
	}
	dialer := tarantool.ProtocolDialer{
		Dialer: mock,
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()

	conn, err := tarantool.Connect(ctx, &dialer,
		tarantool.Opts{
			Timeout:    1000 * time.Second, // Avoid pings.
			SkipSchema: true,
		})

	require.Nil(t, conn)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, mock.conn.writeCnt)
	require.Equal(t, 0, mock.conn.readCnt)
	require.Greater(t, mock.conn.closeCnt, 1)
}

func TestProtocolDialer_Dial_IdentifyFailed(t *testing.T) {
	dialer := tarantool.ProtocolDialer{
		Dialer: &mockIoDialer{
			init: func(conn *mockIoConn) {
				conn.info = tarantool.ProtocolInfo{Version: 1}
				conn.writeWgDelay = 1
				conn.readWgDelay = 2
				conn.readbuf.Write(errResponse)
			},
		},
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})

	require.Error(t, err)
	require.ErrorContains(t, err, "failed to identify")
	if conn != nil {
		_ = conn.Close()
		assert.Fail(t, "connection is not nil")
	}
}

func TestProtocolDialer_Dial_WrongInfo(t *testing.T) {
	dialer := tarantool.ProtocolDialer{
		Dialer: &mockIoDialer{
			init: func(conn *mockIoConn) {
				conn.info = tarantool.ProtocolInfo{Version: 1}
				conn.writeWgDelay = 1
				conn.readWgDelay = 2
				conn.readbuf.Write(idResponse)
			},
		},
		RequiredProtocolInfo: validProtocolInfo,
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})

	require.Error(t, err)
	require.ErrorContains(t, err, "invalid server protocol")
	if conn != nil {
		_ = conn.Close()
		assert.Fail(t, "connection is not nil")
	}
}

func TestProtocolDialer_Dial(t *testing.T) {
	protoInfo := tarantool.ProtocolInfo{
		Auth:     tarantool.ChapSha1Auth,
		Version:  6,
		Features: []iproto.Feature{0x01, 0x15},
	}

	dialer := tarantool.ProtocolDialer{
		Dialer: &mockIoDialer{
			init: func(conn *mockIoConn) {
				conn.info = tarantool.ProtocolInfo{Version: 1}
				conn.writeWgDelay = 1
				conn.readWgDelay = 2
				conn.readbuf.Write(idResponse)
			},
		},
		RequiredProtocolInfo: protoInfo,
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})
	if conn != nil {
		_ = conn.Close()
	}

	require.NoError(t, err)
	assert.NotNil(t, conn)
	assert.Equal(t, protoInfo, conn.ProtocolInfo())
}

func TestGreetingDialer_Dial_DialerError(t *testing.T) {
	dialer := tarantool.GreetingDialer{
		Dialer: mockErrorDialer{
			err: fmt.Errorf("some error"),
		},
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})
	if conn != nil {
		_ = conn.Close()
	}

	require.Error(t, err)
	require.EqualError(t, err, "some error")
}

func TestConn_GreetingDialer_hang_connection(t *testing.T) {
	mock := &mockIoDialer{
		init: func(conn *mockIoConn) {
			conn.readWgDelay = 0
		},
	}
	dialer := tarantool.GreetingDialer{
		Dialer: mock,
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()

	conn, err := tarantool.Connect(ctx, &dialer,
		tarantool.Opts{
			Timeout:    1000 * time.Second, // Avoid pings.
			SkipSchema: true,
		})

	require.Nil(t, conn)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, mock.conn.readCnt)
	require.Greater(t, mock.conn.closeCnt, 1)
}

func TestGreetingDialer_Dial_GreetingFailed(t *testing.T) {
	dialer := tarantool.GreetingDialer{
		Dialer: &mockIoDialer{
			init: func(conn *mockIoConn) {
				conn.writeWgDelay = 1
				conn.readWgDelay = 2
				conn.readbuf.Write(errResponse)
			},
		},
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})

	require.Error(t, err)
	require.ErrorContains(t, err, "failed to read greeting")
	if conn != nil {
		_ = conn.Close()
		assert.Fail(t, "connection is not nil")
	}
}

func TestGreetingDialer_Dial(t *testing.T) {
	dialer := tarantool.GreetingDialer{
		Dialer: &mockIoDialer{
			init: func(conn *mockIoConn) {
				conn.info = tarantool.ProtocolInfo{Version: 1}
				conn.writeWgDelay = 1
				conn.readWgDelay = 3
				conn.readbuf.Write(append(testDialVersion[:], testDialSalt[:]...))
				conn.readbuf.Write(idResponse)
			},
		},
	}

	ctx, cancel := test_helpers.GetConnectContext()
	defer cancel()
	conn, err := dialer.Dial(ctx, tarantool.DialOpts{})
	if conn != nil {
		_ = conn.Close()
	}

	require.NoError(t, err)
	assert.NotNil(t, conn)
	assert.Equal(t, string(testDialVersion[:]), conn.Greeting().Version)
	assert.Equal(t, string(testDialSalt[:44]), conn.Greeting().Salt)
}

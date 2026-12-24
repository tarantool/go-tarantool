package tarantool

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"

	"github.com/tarantool/go-iproto"
	"github.com/vmihailenco/msgpack/v5"
)

const bufSize = 128 * 1024

// Greeting is a message sent by Tarantool on connect.
type Greeting struct {
	// Version is the supported protocol version.
	Version string
	// Salt is used to authenticate a user.
	Salt string
}

// writeFlusher is the interface that groups the basic Write and Flush methods.
type writeFlusher interface {
	io.Writer
	Flush() error
}

// Conn is a generic stream-oriented network connection to a Tarantool
// instance.
type Conn interface {
	// Read reads data from the connection.
	Read(b []byte) (int, error)
	// Write writes data to the connection. There may be an internal buffer for
	// better performance control from a client side.
	Write(b []byte) (int, error)
	// Flush writes any buffered data.
	Flush() error
	// Close closes the connection.
	// Any blocked Read or Flush operations will be unblocked and return
	// errors.
	Close() error
	// Greeting returns server greeting.
	Greeting() Greeting
	// ProtocolInfo returns server protocol info.
	ProtocolInfo() ProtocolInfo
	// Addr returns the connection address.
	Addr() net.Addr
}

// DialOpts is a way to configure a Dial method to create a new Conn.
type DialOpts struct {
	// IoTimeout is a timeout per a network read/write.
	IoTimeout time.Duration
}

// Dialer is the interface that wraps a method to connect to a Tarantool
// instance. The main idea is to provide a ready-to-work connection with
// basic preparation, successful authorization and additional checks.
//
// You can provide your own implementation to Connect() call if
// some functionality is not implemented in the connector. See NetDialer.Dial()
// implementation as example.
type Dialer interface {
	// Dial connects to a Tarantool instance to the address with specified
	// options.
	Dial(ctx context.Context, opts DialOpts) (Conn, error)
}

type tntConn struct {
	net    net.Conn
	reader io.Reader
	writer writeFlusher
}

// Addr makes tntConn satisfy the Conn interface.
func (c *tntConn) Addr() net.Addr {
	return c.net.RemoteAddr()
}

// Read makes tntConn satisfy the Conn interface.
func (c *tntConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

// Write makes tntConn satisfy the Conn interface.
func (c *tntConn) Write(p []byte) (int, error) {
	if l, err := c.writer.Write(p); err != nil {
		return l, err
	} else if l != len(p) {
		return l, errors.New("wrong length written")
	} else {
		return l, nil
	}
}

// Flush makes tntConn satisfy the Conn interface.
func (c *tntConn) Flush() error {
	return c.writer.Flush()
}

// Close makes tntConn satisfy the Conn interface.
func (c *tntConn) Close() error {
	return c.net.Close()
}

// Greeting makes tntConn satisfy the Conn interface.
func (c *tntConn) Greeting() Greeting {
	return Greeting{}
}

// ProtocolInfo makes tntConn satisfy the Conn interface.
func (c *tntConn) ProtocolInfo() ProtocolInfo {
	return ProtocolInfo{}
}

// protocolConn is a wrapper for connections, so they contain the ProtocolInfo.
type protocolConn struct {
	Conn

	protocolInfo ProtocolInfo
}

// ProtocolInfo returns ProtocolInfo of a protocolConn.
func (c *protocolConn) ProtocolInfo() ProtocolInfo {
	return c.protocolInfo
}

// greetingConn is a wrapper for connections, so they contain the Greeting.
type greetingConn struct {
	Conn

	greeting Greeting
}

// Greeting returns Greeting of a greetingConn.
func (c *greetingConn) Greeting() Greeting {
	return c.greeting
}

type netDialer struct {
	address string
}

func (d netDialer) Dial(ctx context.Context, opts DialOpts) (Conn, error) {
	network, address := parseAddress(d.address)
	dialer := net.Dialer{}
	c, err := dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, fmt.Errorf("failed to dial: %w", err)
	}
	return newSocketConn(c, opts), nil
}

func newSocketConn(c net.Conn, opts DialOpts) *tntConn {
	dc := &deadlineIO{to: opts.IoTimeout, c: c}
	return &tntConn{
		net:    c,
		reader: bufio.NewReaderSize(dc, bufSize),
		writer: bufio.NewWriterSize(dc, bufSize),
	}
}

// NetDialer is a basic Dialer implementation.
type NetDialer struct {
	// Address is an address to connect.
	// It could be specified in following ways:
	//
	// - TCP connections (tcp://192.168.1.1:3013, tcp://my.host:3013,
	// tcp:192.168.1.1:3013, tcp:my.host:3013, 192.168.1.1:3013, my.host:3013)
	//
	// - Unix socket, first '/' or '.' indicates Unix socket
	// (unix:///abs/path/tnt.sock, unix:path/tnt.sock, /abs/path/tnt.sock,
	// ./rel/path/tnt.sock, unix/:path/tnt.sock)
	Address string
	// Username for logging in to Tarantool.
	User string
	// User password for logging in to Tarantool.
	Password string
	// RequiredProtocol contains minimal protocol version and
	// list of protocol features that should be supported by
	// Tarantool server. By default, there are no restrictions.
	// Some features change responses of a server and are used by the connector
	// only if they are listed here, see FormattedTuple.
	RequiredProtocolInfo ProtocolInfo
}

// Dial makes NetDialer satisfy the Dialer interface.
func (d NetDialer) Dial(ctx context.Context, opts DialOpts) (Conn, error) {
	dialer := AuthDialer{
		Dialer: ProtocolDialer{
			Dialer: GreetingDialer{
				Dialer: netDialer{
					address: d.Address,
				},
			},
			RequiredProtocolInfo: d.RequiredProtocolInfo,
		},
		Auth:     ChapSha1Auth,
		Username: d.User,
		Password: d.Password,
	}

	return dialer.Dial(ctx, opts)
}

type fdAddr struct {
	Fd uintptr
}

func (a fdAddr) Network() string {
	return "fd"
}

func (a fdAddr) String() string {
	return fmt.Sprintf("fd://%d", a.Fd)
}

type fdConn struct {
	net.Conn

	Addr fdAddr
}

func (c *fdConn) RemoteAddr() net.Addr {
	return c.Addr
}

type fileDialer struct {
	file *os.File
}

func (d fileDialer) Dial(ctx context.Context, opts DialOpts) (Conn, error) {
	if d.file == nil {
		return nil, errors.New("failed to dial: nil socket file")
	}
	c, err := net.FileConn(d.file)
	if err != nil {
		return nil, fmt.Errorf("failed to dial: %w", err)
	}
	return newSocketConn(c, opts), nil
}

// FileDialer uses an already connected socket, for example a file returned by
// [net.TCPConn.File]. It reads the Tarantool greeting and negotiates the
// protocol without authentication. Use Reconnect == 0: a second dial cannot
// establish a fresh session on the same stream. Windows requires Go 1.25+.
type FileDialer struct {
	// File remains owned by the caller, even if Dial fails. Do not use it
	// for I/O while the connection is in use.
	File *os.File
	// RequiredProtocolInfo specifies the minimum version and required features.
	// Some features change responses of a server and are used by the connector
	// only if they are listed here, see FormattedTuple.
	RequiredProtocolInfo ProtocolInfo
}

// Dial creates a connection using [net.FileConn] without closing File.
func (d FileDialer) Dial(ctx context.Context, opts DialOpts) (Conn, error) {
	dialer := ProtocolDialer{
		Dialer:               GreetingDialer{Dialer: fileDialer{file: d.File}},
		RequiredProtocolInfo: d.RequiredProtocolInfo,
	}
	return dialer.Dial(ctx, opts)
}

type fdDialer struct {
	fd uintptr
}

func (d fdDialer) Dial(ctx context.Context, opts DialOpts) (Conn, error) {
	file, err := socketFile(d.fd)
	if err != nil {
		return nil, fmt.Errorf("failed to dial: %w", err)
	}
	c, err := net.FileConn(file)
	closeErr := file.Close()
	if err != nil {
		return nil, fmt.Errorf("failed to dial: %w", err)
	}
	if closeErr != nil {
		_ = c.Close()
		return nil, fmt.Errorf("failed to close temporary socket descriptor: %w", closeErr)
	}
	return newSocketConn(&fdConn{Conn: c, Addr: fdAddr{Fd: d.fd}}, opts), nil
}

// FdDialer uses an inherited socket descriptor on Unix and WASI Preview 1.
// Other platforms return [errors.ErrUnsupported]. Use [FileDialer] if you
// have an *os.File. Leave Reconnect at zero: the same stream cannot
// establish a fresh Tarantool session.
type FdDialer struct {
	// On Unix, the caller owns Fd and must keep it open during Dial.
	// On WASI Preview 1, Dial takes ownership even on failure. Never close
	// or reuse that descriptor: its number may have been reassigned.
	Fd uintptr
	// RequiredProtocol contains minimal protocol version and
	// list of protocol features that should be supported by
	// Tarantool server. By default, there are no restrictions.
	// Some features change responses of a server and are used by the connector
	// only if they are listed here, see FormattedTuple.
	RequiredProtocolInfo ProtocolInfo
}

// Dial makes FdDialer satisfy the Dialer interface.
func (d FdDialer) Dial(ctx context.Context, opts DialOpts) (Conn, error) {
	dialer := ProtocolDialer{
		Dialer: GreetingDialer{
			Dialer: fdDialer{
				fd: d.Fd,
			},
		},
		RequiredProtocolInfo: d.RequiredProtocolInfo,
	}

	return dialer.Dial(ctx, opts)
}

// AuthDialer is a dialer-wrapper that does authentication of a user.
type AuthDialer struct {
	// Dialer is a base dialer.
	Dialer Dialer
	// Authentication options.
	Auth Auth
	// Username is a name of a user for authentication.
	Username string
	// Password is a user password for authentication.
	Password string
}

// Dial makes AuthDialer satisfy the Dialer interface.
func (d AuthDialer) Dial(ctx context.Context, opts DialOpts) (Conn, error) {
	conn, err := d.Dialer.Dial(ctx, opts)
	if err != nil {
		return conn, err
	}

	greeting := conn.Greeting()
	if greeting.Salt == "" {
		_ = conn.Close()
		return nil, fmt.Errorf("failed to authenticate: " +
			"an invalid connection without salt")
	}

	if d.Username == "" {
		return conn, nil
	}

	protocolAuth := conn.ProtocolInfo().Auth
	if d.Auth == AutoAuth {
		if protocolAuth != AutoAuth {
			d.Auth = protocolAuth
		} else {
			d.Auth = ChapSha1Auth
		}
	}

	if err := authenticate(ctx, conn, d.Auth, d.Username, d.Password,
		conn.Greeting().Salt); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("failed to authenticate: %w", err)
	}
	return conn, nil
}

// ProtocolDialer is a dialer-wrapper that reads and fills the ProtocolInfo
// of a connection.
type ProtocolDialer struct {
	// Dialer is a base dialer.
	Dialer Dialer
	// RequiredProtocol contains minimal protocol version and
	// list of protocol features that should be supported by
	// Tarantool server. By default, there are no restrictions.
	// Some features change responses of a server and are used by the connector
	// only if they are listed here, see FormattedTuple.
	RequiredProtocolInfo ProtocolInfo
}

// Dial makes ProtocolDialer satisfy the Dialer interface.
func (d ProtocolDialer) Dial(ctx context.Context, opts DialOpts) (Conn, error) {
	conn, err := d.Dialer.Dial(ctx, opts)
	if err != nil {
		return conn, err
	}

	protocolConn := protocolConn{
		Conn:         conn,
		protocolInfo: d.RequiredProtocolInfo,
	}

	protocolConn.protocolInfo, err = identify(ctx, &protocolConn, d.RequiredProtocolInfo)
	if err != nil {
		_ = protocolConn.Close()
		return nil, fmt.Errorf("failed to identify: %w", err)
	}

	err = checkProtocolInfo(d.RequiredProtocolInfo, protocolConn.protocolInfo)
	if err != nil {
		_ = protocolConn.Close()
		return nil, fmt.Errorf("invalid server protocol: %w", err)
	}

	return &protocolConn, nil
}

// GreetingDialer is a dialer-wrapper that reads and fills the Greeting
// of a connection.
type GreetingDialer struct {
	// Dialer is a base dialer.
	Dialer Dialer
}

// Dial makes GreetingDialer satisfy the Dialer interface.
func (d GreetingDialer) Dial(ctx context.Context, opts DialOpts) (Conn, error) {
	conn, err := d.Dialer.Dial(ctx, opts)
	if err != nil {
		return conn, err
	}

	greetingConn := greetingConn{
		Conn: conn,
	}
	version, salt, err := readGreeting(ctx, &greetingConn)
	if err != nil {
		_ = greetingConn.Close()
		return nil, fmt.Errorf("failed to read greeting: %w", err)
	}

	greetingConn.greeting = Greeting{
		Version: version,
		Salt:    salt,
	}

	return &greetingConn, err
}

// parseAddress split address into network and address parts.
func parseAddress(address string) (string, string) {
	network := "tcp"
	addrLen := len(address)

	switch {
	case addrLen > 0 && (address[0] == '.' || address[0] == '/'):
		network = "unix"
	case addrLen >= 7 && address[0:7] == "unix://":
		network = "unix"
		address = address[7:]
	case addrLen >= 5 && address[0:5] == "unix:":
		network = "unix"
		address = address[5:]
	case addrLen >= 6 && address[0:6] == "unix/:":
		network = "unix"
		address = address[6:]
	case addrLen >= 6 && address[0:6] == "tcp://":
		address = address[6:]
	case addrLen >= 4 && address[0:4] == "tcp:":
		address = address[4:]
	}

	return network, address
}

// ioWaiter waits in a background until an io operation done or a context
// is expired. It closes the connection and writes a context error into the
// output channel on context expiration.
//
// A user of the helper should close the first output channel after an IO
// operation done and read an error from a second channel to get the result
// of waiting.
func ioWaiter(ctx context.Context, conn Conn) (chan<- struct{}, <-chan error) {
	doneIO := make(chan struct{})
	doneWait := make(chan error, 1)

	go func() {
		defer close(doneWait)

		select {
		case <-ctx.Done():
			_ = conn.Close()
			<-doneIO
			doneWait <- ctx.Err()
		case <-doneIO:
			doneWait <- nil
		}
	}()

	return doneIO, doneWait
}

// readGreeting reads a greeting message.
func readGreeting(ctx context.Context, conn Conn) (string, string, error) {
	var version, salt string

	doneRead, doneWait := ioWaiter(ctx, conn)

	data := make([]byte, 128)
	_, err := io.ReadFull(conn, data)

	close(doneRead)

	if err == nil {
		version = bytes.NewBuffer(data[:64]).String()
		salt = bytes.NewBuffer(data[64:108]).String()
	}

	if waitErr := <-doneWait; waitErr != nil {
		err = waitErr
	}

	return version, salt, err
}

// identify sends info about client protocol, receives info
// about server protocol in response and stores it in the connection.
func identify(ctx context.Context, conn Conn, required ProtocolInfo) (ProtocolInfo, error) {
	var info ProtocolInfo

	req := NewIdRequest(declaredProtocolInfo(required))
	if err := writeRequest(ctx, conn, req); err != nil {
		return info, err
	}

	resp, err := readResponse(ctx, conn, req)
	if err != nil {
		if resp != nil &&
			resp.Header().Error == iproto.ER_UNKNOWN_REQUEST_TYPE {
			// IPROTO_ID requests are not supported by server.
			return info, nil
		}
		return info, err
	}
	defer resp.Release()
	data, err := resp.Decode()
	if err != nil {
		return info, err
	}

	if len(data) == 0 {
		return info, errors.New("unexpected response: no data")
	}

	info, ok := data[0].(ProtocolInfo)
	if !ok {
		return info, errors.New("unexpected response: wrong data")
	}

	return info, nil
}

// checkProtocolInfo checks that required protocol version is
// and protocol features are supported.
func checkProtocolInfo(required ProtocolInfo, actual ProtocolInfo) error {
	if required.Version > actual.Version {
		return fmt.Errorf("protocol version %d is not supported",
			required.Version)
	}

	// It seems that iterating over a small list is way faster
	// than building a map: https://stackoverflow.com/a/52710077/11646599
	var missed []string
	for _, requiredFeature := range required.Features {
		found := false
		for _, actualFeature := range actual.Features {
			if requiredFeature == actualFeature {
				found = true
			}
		}
		if !found {
			missed = append(missed, requiredFeature.String())
		}
	}

	switch {
	case len(missed) == 1:
		return fmt.Errorf("protocol feature %s is not supported", missed[0])
	case len(missed) > 1:
		joined := strings.Join(missed, ", ")
		return fmt.Errorf("protocol features %s are not supported", joined)
	default:
		return nil
	}
}

// authenticate authenticates for a connection.
func authenticate(ctx context.Context, c Conn, auth Auth, user, pass, salt string) error {
	var req Request
	var err error
	var resp Response

	switch auth {
	case ChapSha1Auth:
		req, err = newChapSha1AuthRequest(user, pass, salt)
		if err != nil {
			return err
		}
	case PapSha256Auth:
		req = newPapSha256AuthRequest(user, pass)
	default:
		return errors.New("unsupported method " + auth.String())
	}

	if err = writeRequest(ctx, c, req); err != nil {
		return err
	}
	if resp, err = readResponse(ctx, c, req); err != nil {
		return err
	}
	resp.Release()
	return nil
}

// writeRequest writes a request to the writer.
func writeRequest(ctx context.Context, conn Conn, req Request) error {
	var packet smallWBuf
	err := pack(&packet, msgpack.NewEncoder(&packet), 0, req, ignoreStreamId, nil)

	if err != nil {
		return fmt.Errorf("pack error: %w", err)
	}

	doneWrite, doneWait := ioWaiter(ctx, conn)

	_, err = conn.Write(packet.b)

	close(doneWrite)

	if waitErr := <-doneWait; waitErr != nil {
		err = waitErr
	}

	if err != nil {
		return fmt.Errorf("write error: %w", err)
	}

	doneWrite, doneWait = ioWaiter(ctx, conn)

	err = conn.Flush()

	close(doneWrite)

	if waitErr := <-doneWait; waitErr != nil {
		err = waitErr
	}

	if err != nil {
		return fmt.Errorf("flush error: %w", err)
	}

	if waitErr := <-doneWait; waitErr != nil {
		err = waitErr
	}

	return err
}

// readResponse reads a response from the reader.
func readResponse(ctx context.Context, conn Conn, req Request) (Response, error) {
	var lenbuf [packetLengthBytes]byte

	doneRead, doneWait := ioWaiter(ctx, conn)

	buf, err := read(conn, lenbuf[:], nil)

	close(doneRead)

	if waitErr := <-doneWait; waitErr != nil {
		err = waitErr
	}

	if err != nil {
		return nil, fmt.Errorf("read error: %w", err)
	}

	d := getDecoder(&buf)
	defer putDecoder(d)

	header, _, err := decodeHeader(d, &buf)
	if err != nil {
		return nil, fmt.Errorf("decode response header error: %w", err)
	}

	resp, err := req.Response(header, &buf)
	if err != nil {
		return nil, fmt.Errorf("creating response error: %w", err)
	}

	_, err = resp.Decode()
	if err != nil {
		var serverErr ServerError
		if errors.As(err, &serverErr) {
			return resp, err
		}
		resp.Release()
		return nil, fmt.Errorf("decode response body error: %w", err)
	}

	return resp, nil
}

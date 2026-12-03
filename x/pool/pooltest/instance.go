// Package pooltest provides fake Tarantool instances to test code that uses
// the x/pool package without running Tarantool.
//
// Experimental: the package is a part of the x/pool prototype. Its API may
// change or be removed in any release without notice.
//
// An Instance speaks just enough IPROTO for a pool: it answers every request
// with an empty successful response (CALL and EVAL with the result set by
// SetResult),
// reports its role through the box.status event, delivers events of
// Broadcast to watchers, and can be taken down and up. It counts the served
// requests by type, so a test can check where a pool has routed a request.
package pooltest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"

	"github.com/tarantool/go-iproto"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/tarantool/go-tarantool/v3"
)

const boxStatusKey = "box.status"

// ErrDown is returned by the dialer of an instance that is down.
var ErrDown = errors.New("pooltest: instance is down")

// Instance is a fake Tarantool instance. It is safe for concurrent use.
type Instance struct {
	name string

	mu     sync.Mutex
	down   bool
	conns  map[*conn]struct{}
	values map[string]*value
	result []any
	// errCode and errMsg are the error of CALL and EVAL requests if
	// failing is set.
	failing bool
	errCode iproto.Error
	errMsg  string
	served  map[iproto.Type]int
}

// value is a broadcast value with its version.
type value struct {
	data    any
	version int64
}

// NewInstance creates a running writable instance, like a fresh Tarantool
// with read_only = false.
func NewInstance(name string) *Instance {
	i := &Instance{
		name:   name,
		conns:  make(map[*conn]struct{}),
		values: make(map[string]*value),
		served: make(map[iproto.Type]int),
	}
	i.values[boxStatusKey] = &value{data: boxStatus(false), version: 1}
	return i
}

func boxStatus(ro bool) map[string]any {
	return map[string]any{"is_ro": ro, "is_ro_cfg": ro, "status": "running"}
}

// Name returns the instance name.
func (i *Instance) Name() string { return i.name }

// Dialer returns a dialer that connects to the instance. The connection
// address is the instance name.
func (i *Instance) Dialer() tarantool.Dialer { return dialer{i: i} }

// SetReadOnly changes the role of the instance, like box.cfg{read_only = ro},
// and notifies the box.status watchers.
func (i *Instance) SetReadOnly(ro bool) {
	i.Broadcast(boxStatusKey, boxStatus(ro))
}

// Broadcast sets a value for the key and notifies its watchers, like
// box.broadcast.
func (i *Instance) Broadcast(key string, data any) {
	i.mu.Lock()
	defer i.mu.Unlock()

	v := i.values[key]
	if v == nil {
		v = &value{}
		i.values[key] = v
	}
	v.data = data
	v.version++
	for c := range i.conns {
		c.notify(key, v)
	}
}

// SetResult sets the result of CALL and EVAL requests and clears an error
// set by SetError. They return an empty result by default. Other requests,
// SELECT included, always return an empty result, so a connection loads an
// empty schema.
func (i *Instance) SetResult(data ...any) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.result = data
	i.failing = false
}

// SetError makes CALL and EVAL requests fail with a server error with the
// code and the message, as Tarantool does, for example, for a cluster that
// has become passive. SetResult clears it.
func (i *Instance) SetError(code iproto.Error, msg string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.failing = true
	i.errCode = code
	i.errMsg = msg
}

// Down closes all connections to the instance and makes new ones fail.
func (i *Instance) Down() {
	i.mu.Lock()
	i.down = true
	conns := make([]*conn, 0, len(i.conns))
	for c := range i.conns {
		conns = append(conns, c)
	}
	i.mu.Unlock()

	for _, c := range conns {
		_ = c.Close()
	}
}

// Up lets new connections to the instance succeed again.
func (i *Instance) Up() {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.down = false
}

// Served returns the number of answered requests of the type, for example
// iproto.IPROTO_CALL.
func (i *Instance) Served(t iproto.Type) int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.served[t]
}

// Conns returns the number of open connections to the instance.
func (i *Instance) Conns() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return len(i.conns)
}

type dialer struct {
	i *Instance
}

func (d dialer) Dial(context.Context, tarantool.DialOpts) (tarantool.Conn, error) {
	d.i.mu.Lock()
	defer d.i.mu.Unlock()
	if d.i.down {
		return nil, fmt.Errorf("dial %s: %w", d.i.name, ErrDown)
	}
	c := &conn{i: d.i, watches: make(map[string]*watch)}
	c.cond = sync.NewCond(&c.mu)
	d.i.conns[c] = struct{}{}
	return c, nil
}

// conn is a server side of a connection. Lock order: Instance.mu, then
// conn.mu.
type conn struct {
	i *Instance

	mu      sync.Mutex
	cond    *sync.Cond
	in      []byte
	out     bytes.Buffer
	closed  bool
	watches map[string]*watch
}

// watch is a subscription of a connection to a key.
type watch struct {
	// sent is the version of the last sent event.
	sent int64
	// acked is true if the client has acknowledged the last event.
	acked bool
}

var _ tarantool.Conn = (*conn)(nil)

func (c *conn) Read(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for c.out.Len() == 0 && !c.closed {
		c.cond.Wait()
	}
	if c.out.Len() == 0 {
		return 0, io.EOF
	}
	return c.out.Read(b)
}

func (c *conn) Write(b []byte) (int, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return 0, net.ErrClosed
	}
	c.in = append(c.in, b...)
	frames := c.takeFrames()
	c.mu.Unlock()

	for _, frame := range frames {
		if err := c.handle(frame); err != nil {
			_ = c.Close()
			return 0, err
		}
	}
	return len(b), nil
}

// takeFrames cuts complete requests out of the input buffer.
func (c *conn) takeFrames() [][]byte {
	var frames [][]byte
	for len(c.in) >= 5 {
		if c.in[0] != 0xce {
			// Not a request framing: drop the garbage.
			c.in = nil
			break
		}
		size := int(binary.BigEndian.Uint32(c.in[1:5]))
		if len(c.in) < 5+size {
			break
		}
		frames = append(frames, append([]byte(nil), c.in[5:5+size]...))
		c.in = c.in[5+size:]
	}
	return frames
}

func (c *conn) Flush() error { return nil }

func (c *conn) Close() error {
	c.i.mu.Lock()
	delete(c.i.conns, c)
	c.i.mu.Unlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.cond.Broadcast()
	return nil
}

func (c *conn) Greeting() tarantool.Greeting {
	return tarantool.Greeting{Version: "Tarantool 3.9.0 (Binary) pooltest"}
}

func (c *conn) ProtocolInfo() tarantool.ProtocolInfo {
	return tarantool.ProtocolInfo{
		Version: 6,
		Features: []iproto.Feature{
			iproto.IPROTO_FEATURE_WATCHERS,
			iproto.IPROTO_FEATURE_WATCH_ONCE,
		},
	}
}

func (c *conn) Addr() net.Addr { return addr(c.i.name) }

type addr string

func (a addr) Network() string { return "pooltest" }
func (a addr) String() string  { return string(a) }

// handle answers a request.
func (c *conn) handle(frame []byte) error {
	d := msgpack.NewDecoder(bytes.NewReader(frame))
	rtype, sync, err := decodeHeader(d)
	if err != nil {
		return err
	}

	switch rtype {
	case iproto.IPROTO_WATCH, iproto.IPROTO_UNWATCH:
		key, err := decodeEventKey(d)
		if err != nil {
			return err
		}
		c.i.mu.Lock()
		defer c.i.mu.Unlock()
		if rtype == iproto.IPROTO_WATCH {
			c.watch(key)
		} else {
			c.mu.Lock()
			delete(c.watches, key)
			c.mu.Unlock()
		}
		// Asynchronous requests have no response.
		return nil
	case iproto.IPROTO_WATCH_ONCE:
		key, err := decodeEventKey(d)
		if err != nil {
			return err
		}
		c.i.mu.Lock()
		defer c.i.mu.Unlock()
		c.i.served[rtype]++
		var data []any
		if v := c.i.values[key]; v != nil {
			data = []any{v.data}
		}
		return c.respond(sync, data)
	default:
		c.i.mu.Lock()
		defer c.i.mu.Unlock()
		c.i.served[rtype]++
		var data []any
		switch rtype {
		case iproto.IPROTO_CALL, iproto.IPROTO_CALL_16, iproto.IPROTO_EVAL:
			if c.i.failing {
				return c.respondError(sync, c.i.errCode, c.i.errMsg)
			}
			data = c.i.result
		default:
		}
		if data == nil {
			data = []any{}
		}
		return c.respond(sync, data)
	}
}

// watch handles IPROTO_WATCH: the first one subscribes, the next ones
// acknowledge the last event. Instance.mu must be held.
func (c *conn) watch(key string) {
	c.mu.Lock()
	w := c.watches[key]
	if w == nil {
		w = &watch{sent: -1}
		c.watches[key] = w
	}
	w.acked = true
	c.mu.Unlock()

	v := c.i.values[key]
	if v == nil {
		v = &value{}
	}
	c.notify(key, v)
}

// notify sends an event if the client has acknowledged the previous one and
// has not seen this version. Instance.mu must be held.
func (c *conn) notify(key string, v *value) {
	c.mu.Lock()
	defer c.mu.Unlock()

	w := c.watches[key]
	if w == nil || !w.acked || w.sent >= v.version {
		return
	}
	w.sent = v.version
	w.acked = false

	var body bytes.Buffer
	e := msgpack.NewEncoder(&body)
	_ = e.EncodeMapLen(2)
	_ = e.EncodeUint(uint64(iproto.IPROTO_EVENT_KEY))
	_ = e.EncodeString(key)
	_ = e.EncodeUint(uint64(iproto.IPROTO_EVENT_DATA))
	_ = e.Encode(v.data)
	c.writeLocked(iproto.IPROTO_EVENT, 0, body.Bytes())
}

// respond sends a successful response with data.
func (c *conn) respond(sync uint64, data []any) error {
	var body bytes.Buffer
	e := msgpack.NewEncoder(&body)
	if err := e.EncodeMapLen(1); err != nil {
		return err
	}
	if err := e.EncodeUint(uint64(iproto.IPROTO_DATA)); err != nil {
		return err
	}
	if err := e.Encode(data); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.writeLocked(iproto.IPROTO_OK, sync, body.Bytes())
	return nil
}

// respondError answers a request with a server error.
func (c *conn) respondError(sync uint64, code iproto.Error, msg string) error {
	var body bytes.Buffer
	e := msgpack.NewEncoder(&body)
	if err := e.EncodeMapLen(1); err != nil {
		return err
	}
	if err := e.EncodeUint(uint64(iproto.IPROTO_ERROR_24)); err != nil {
		return err
	}
	if err := e.EncodeString(msg); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.writeLocked(iproto.IPROTO_TYPE_ERROR|iproto.Type(code), sync, body.Bytes())
	return nil
}

// writeLocked frames a packet into the output buffer. conn.mu must be held.
func (c *conn) writeLocked(code iproto.Type, sync uint64, body []byte) {
	if c.closed {
		return
	}

	var header bytes.Buffer
	e := msgpack.NewEncoder(&header)
	_ = e.EncodeMapLen(3)
	_ = e.EncodeUint(uint64(iproto.IPROTO_REQUEST_TYPE))
	_ = e.EncodeUint(uint64(code))
	_ = e.EncodeUint(uint64(iproto.IPROTO_SYNC))
	_ = e.EncodeUint(sync)
	_ = e.EncodeUint(uint64(iproto.IPROTO_SCHEMA_VERSION))
	_ = e.EncodeUint(1)

	var size [5]byte
	size[0] = 0xce
	binary.BigEndian.PutUint32(size[1:], uint32(header.Len()+len(body)))
	c.out.Write(size[:])
	c.out.Write(header.Bytes())
	c.out.Write(body)
	c.cond.Broadcast()
}

func decodeHeader(d *msgpack.Decoder) (iproto.Type, uint64, error) {
	n, err := d.DecodeMapLen()
	if err != nil {
		return 0, 0, err
	}
	var (
		rtype iproto.Type
		sync  uint64
	)
	for range n {
		key, err := d.DecodeInt()
		if err != nil {
			return 0, 0, err
		}
		switch iproto.Key(key) {
		case iproto.IPROTO_REQUEST_TYPE:
			t, err := d.DecodeInt()
			if err != nil {
				return 0, 0, err
			}
			rtype = iproto.Type(t)
		case iproto.IPROTO_SYNC:
			if sync, err = d.DecodeUint64(); err != nil {
				return 0, 0, err
			}
		default:
			if err := d.Skip(); err != nil {
				return 0, 0, err
			}
		}
	}
	return rtype, sync, nil
}

func decodeEventKey(d *msgpack.Decoder) (string, error) {
	n, err := d.DecodeMapLen()
	if err != nil {
		return "", err
	}
	for range n {
		key, err := d.DecodeInt()
		if err != nil {
			return "", err
		}
		if iproto.Key(key) == iproto.IPROTO_EVENT_KEY {
			return d.DecodeString()
		}
		if err := d.Skip(); err != nil {
			return "", err
		}
	}
	return "", errors.New("pooltest: no event key")
}

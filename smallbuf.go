package tarantool

import (
	"errors"
	"io"
)

type smallBuf struct {
	b     []byte
	p     int
	ptr   *[]byte
	alloc Allocator
	// checked is true if the rest of the buffer is a value checked by
	// CheckLast.
	checked bool
	// denied are sorted positions in the checked value where ReadByte fails,
	// see msgpackChecker.
	denied []int
	// nextDenied is an index of the first denied position that is not less
	// than the current one. It is updated by ReadByte.
	nextDenied int
}

// Check checks that the MessagePack value at the current position is safe to
// decode. It must be called before decoding of data received from a network.
//
// It returns a position after the value.
func (s *smallBuf) Check() (int, error) {
	data, denied, end, err := checkMsgpack(s.b, s.p, s.denied)
	if err != nil {
		return 0, err
	}

	s.b = data
	s.denied = denied
	s.nextDenied = 0

	return end, nil
}

// CheckLast is like Check, but for the last value in the buffer. It drops all data
// after the value, so a decoder that reads more values than expected does not get
// to data that is not checked.
func (s *smallBuf) CheckLast() error {
	if s.checked {
		return nil
	}

	end, err := s.Check()
	if err != nil {
		return err
	}

	s.b = s.b[:end]
	s.checked = true

	return nil
}

func (s *smallBuf) Read(d []byte) (l int, err error) {
	l = len(s.b) - s.p
	if l == 0 && len(d) > 0 {
		return 0, io.EOF
	}
	if l > len(d) {
		l = len(d)
	}
	copy(d, s.b[s.p:])
	s.p += l
	return l, nil
}

func (s *smallBuf) ReadByte() (b byte, err error) {
	if s.p == len(s.b) {
		return 0, io.EOF
	}
	if s.nextDenied < len(s.denied) && s.isDenied() {
		return 0, errMsgpackExtAsMap
	}
	b = s.b[s.p]
	s.p++
	return b, nil
}

// isDenied returns true if a byte at the current position must not be read by
// ReadByte.
func (s *smallBuf) isDenied() bool {
	for s.nextDenied < len(s.denied) && s.denied[s.nextDenied] < s.p {
		s.nextDenied++
	}
	return s.nextDenied < len(s.denied) && s.denied[s.nextDenied] == s.p
}

func (s *smallBuf) UnreadByte() error {
	if s.p == 0 {
		return errors.New("could not unread")
	}
	s.p--
	return nil
}

func (s *smallBuf) Len() int {
	return len(s.b) - s.p
}

func (s *smallBuf) Bytes() []byte {
	if len(s.b) > s.p {
		return s.b[s.p:]
	}
	return nil
}

func (s *smallBuf) Offset() int {
	return s.p
}

func (s *smallBuf) Seek(offset int) error {
	if offset < 0 {
		return errors.New("too small offset")
	}
	if offset > len(s.b) {
		return errors.New("too big offset")
	}
	s.p = offset
	s.nextDenied = 0
	return nil
}

func createBuf(a Allocator, size int) smallBuf {
	if a == nil {
		return smallBuf{b: make([]byte, size)}
	}

	ptr := a.Get(size)
	if ptr == nil {
		return smallBuf{b: make([]byte, size)}
	}

	return smallBuf{b: *ptr, ptr: ptr, alloc: a}
}

func (s *smallBuf) Release() {
	if s.alloc != nil && s.ptr != nil {
		s.alloc.Put(s.ptr)
	}
}

type smallWBuf struct {
	b   []byte
	sum uint
	n   uint
}

func (s *smallWBuf) Write(b []byte) (int, error) {
	s.b = append(s.b, b...)
	return len(s.b), nil
}

func (s *smallWBuf) WriteByte(b byte) error {
	s.b = append(s.b, b)
	return nil
}

func (s *smallWBuf) WriteString(ss string) (int, error) {
	s.b = append(s.b, ss...)
	return len(ss), nil
}

func (s smallWBuf) Len() int {
	return len(s.b)
}

func (s smallWBuf) Cap() int {
	return cap(s.b)
}

func (s *smallWBuf) Trunc(n int) {
	s.b = s.b[:n]
}

func (s *smallWBuf) Reset() {
	s.sum = uint(uint64(s.sum)*15/16) + uint(len(s.b))
	if s.n < 16 {
		s.n++
	}
	if cap(s.b) > 1024 && s.sum/s.n < uint(cap(s.b))/4 {
		s.b = make([]byte, 0, s.sum/s.n)
	} else {
		s.b = s.b[:0]
	}
}

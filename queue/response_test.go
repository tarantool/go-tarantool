package queue_test

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/queue"
)

// bodyConnector returns a response with the body for any request.
type bodyConnector struct {
	tarantool.Connector

	body []byte
}

func (c bodyConnector) Do(req tarantool.Request) tarantool.Future {
	fut, err := tarantool.NewFutureWithResponse(req, tarantool.Header{},
		bytes.NewReader(c.body))
	if err != nil {
		return tarantool.NewFutureWithErr(req, err)
	}
	return fut
}

func (c bodyConnector) ConfiguredTimeout() time.Duration {
	return time.Second
}

func newBodyQueue(body ...byte) queue.Queue {
	return queue.New(bodyConnector{body: body}, "test")
}

func TestQueue_unexpectedResponse(t *testing.T) {
	requests := map[string]func(q queue.Queue) error{
		"Exists": func(q queue.Queue) error {
			_, err := q.Exists()
			return err
		},
		"Identify": func(q queue.Queue) error {
			_, err := q.Identify(nil)
			return err
		},
		"State": func(q queue.Queue) error {
			_, err := q.State()
			return err
		},
	}

	for name, request := range requests {
		t.Run(name, func(t *testing.T) {
			q := newBodyQueue(0x81, byte(iproto.IPROTO_DATA), 0x91, 0x01)
			require.ErrorContains(t, request(q), "unexpected type of the response")

			q = newBodyQueue(0x81, byte(iproto.IPROTO_DATA), 0x90)
			if name == "Exists" {
				require.NoError(t, request(q))
			} else {
				require.ErrorContains(t, request(q), "unexpected empty response")
			}
		})
	}
}

// Data of a task that does not fit into a user's value is ignored. But the rest of
// the response must not be decoded from the middle of the data.
func TestQueue_taskDataMismatch(t *testing.T) {
	body := append([]byte{0x82, byte(iproto.IPROTO_DATA), 0x91, 0x93, 0x01, 0xa1, 't',
		0xc4, byte(iproto.IPROTO_ERROR), 0x81, 0x00, 0xdd, 0xff, 0xff, 0xff, 0xff},
		make([]byte, 75)...)
	body = append(body, 0x7f, 0x00)

	var data int
	task, err := newBodyQueue(body...).TakeTyped(&data)
	require.NoError(t, err)
	require.Equal(t, uint64(1), task.Id())
	require.Equal(t, "t", task.Status())

	task, err = newBodyQueue(body...).Put("data")
	require.NoError(t, err)
	require.Equal(t, uint64(1), task.Id())
	require.Equal(t, "data", task.Data())
}

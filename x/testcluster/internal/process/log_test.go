package process

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// testTimeout limits operations that are expected to succeed.
const testTimeout = 20 * time.Second

func testContext(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)

	return ctx
}

func openTestLog(t *testing.T) *Log {
	t.Helper()

	log, err := OpenLog(filepath.Join(t.TempDir(), "test.log"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = log.Close() })

	return log
}

// appendLog writes to the log the way a process does.
func appendLog(t *testing.T, log *Log, text string) {
	t.Helper()

	_, err := log.file.WriteString(text)
	require.NoError(t, err)
}

func readLog(t *testing.T, log *Log) string {
	t.Helper()

	data, err := os.ReadFile(log.Path())
	require.NoError(t, err)

	return string(data)
}

func TestOpenLog_appends(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.log")

	for _, text := range []string{"first\n", "second\n"} {
		log, err := OpenLog(path)
		require.NoError(t, err)
		require.Equal(t, path, log.Path())

		appendLog(t, log, text)
		require.NoError(t, log.Close())
	}

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "first\nsecond\n", string(data))
}

func TestOpenLog_error(t *testing.T) {
	_, err := OpenLog(filepath.Join(t.TempDir(), "missing", "test.log"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestLog_Mark(t *testing.T) {
	log := openTestLog(t)

	require.NoError(t, log.Mark("run 1"))
	appendLog(t, log, "complete\n")
	require.NoError(t, log.Mark("run 2"))
	appendLog(t, log, "partial")
	require.NoError(t, log.Mark("run 3"))

	require.Equal(t, "run 1\ncomplete\nrun 2\npartial\nrun 3\n", readLog(t, log))

	require.NoError(t, log.Close())
	require.ErrorIs(t, log.Mark("run 4"), os.ErrClosed)
}

func TestLog_Size(t *testing.T) {
	log := openTestLog(t)

	size, err := log.Size()
	require.NoError(t, err)
	require.Zero(t, size)

	appendLog(t, log, "12345\n")

	size, err = log.Size()
	require.NoError(t, err)
	require.EqualValues(t, 6, size)
}

func TestLog_Tail(t *testing.T) {
	cases := []struct {
		name     string
		content  string
		n        int
		expected string
	}{
		{"empty file", "", 5, ""},
		{"zero lines", "a\nb\n", 0, ""},
		{"negative number", "a\nb\n", -1, ""},
		{"last line", "a\nb\n", 1, "b"},
		{"partial last line", "a\nb\nc", 2, "b\nc"},
		{"exact number of lines", "a\nb\n", 2, "a\nb"},
		{"more than lines", "a\nb\n", 10, "a\nb"},
		{"empty lines", "a\n\n\n", 2, "\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			log := openTestLog(t)
			appendLog(t, log, tc.content)

			require.Equal(t, tc.expected, log.Tail(tc.n))
		})
	}
}

func TestLog_Tail_bigFile(t *testing.T) {
	const count = 2000

	lines := make([]string, 0, count)
	for i := range count {
		lines = append(lines, fmt.Sprintf("line %d", i))
	}

	log := openTestLog(t)
	appendLog(t, log, strings.Join(lines, "\n")+"\n")

	size, err := log.Size()
	require.NoError(t, err)
	require.Greater(t, size, int64(3*tailChunkSize))

	// Sizes of the results cover one chunk, several ones and the whole file.
	for _, n := range []int{1, 10, 500, 1000, 1500, count - 1, count, count + 1} {
		require.Equal(t, strings.Join(lines[max(count-n, 0):], "\n"), log.Tail(n), "n = %d", n)
	}
}

func TestLog_Tail_chunkBoundary(t *testing.T) {
	// The newline is the last byte before a chunk, then the first one of it.
	for _, length := range []int{tailChunkSize, tailChunkSize - 1} {
		log := openTestLog(t)
		last := strings.Repeat("x", length)
		appendLog(t, log, "first\n"+last)

		require.Equal(t, last, log.Tail(1))
		require.Equal(t, "first\n"+last, log.Tail(2))
	}
}

func TestLog_Tail_afterClose(t *testing.T) {
	log := openTestLog(t)
	appendLog(t, log, "line\n")
	require.NoError(t, log.Close())

	require.Equal(t, "line", log.Tail(1))

	require.NoError(t, os.Remove(log.Path()))
	require.Empty(t, log.Tail(1))
}

func TestLog_Wait_existing(t *testing.T) {
	log := openTestLog(t)
	appendLog(t, log, "one\nready 1\ntwo\nready 2\n")

	re := regexp.MustCompile(`^ready \d$`)
	ctx := testContext(t)

	line, next, err := log.Wait(ctx, re, 0, nil)
	require.NoError(t, err)
	require.Equal(t, "ready 1", line)
	require.EqualValues(t, len("one\nready 1\n"), next)

	line, next, err = log.Wait(ctx, re, next, nil)
	require.NoError(t, err)
	require.Equal(t, "ready 2", line)

	size, err := log.Size()
	require.NoError(t, err)
	require.Equal(t, size, next)
}

func TestLog_Wait_middleOfLine(t *testing.T) {
	log := openTestLog(t)
	appendLog(t, log, "one two\n")

	line, next, err := log.Wait(testContext(t), regexp.MustCompile("two"), 4, nil)
	require.NoError(t, err)
	require.Equal(t, "two", line)
	require.EqualValues(t, 8, next)
}

func TestLog_Wait_longLine(t *testing.T) {
	log := openTestLog(t)
	// It is longer than the buffer of the reader.
	long := strings.Repeat("x", 100_000) + " ready"
	appendLog(t, log, "one\n"+long+"\n")

	line, _, err := log.Wait(testContext(t), regexp.MustCompile("ready"), 0, nil)
	require.NoError(t, err)
	require.Equal(t, long, line)
}

func TestLog_Wait_twoParts(t *testing.T) {
	log := openTestLog(t)
	appendLog(t, log, "one\nrea")

	written := make(chan error, 1)

	go func() {
		// Let Wait read the first part. The result does not depend on it.
		time.Sleep(3 * pollInterval)

		_, err := log.file.WriteString("dy\n")
		written <- err
	}()

	// The first part matches too, but the line is not complete.
	line, next, err := log.Wait(testContext(t), regexp.MustCompile("rea"), 0, nil)
	require.NoError(t, err)
	require.Equal(t, "ready", line)
	require.EqualValues(t, len("one\nready\n"), next)
	require.NoError(t, <-written)
}

func TestLog_Wait_deadline(t *testing.T) {
	log := openTestLog(t)
	// A partial line is not a match while the process is running.
	appendLog(t, log, "one\nready")

	ctx, cancel := context.WithTimeout(context.Background(), 3*pollInterval)
	defer cancel()

	_, _, err := log.Wait(ctx, regexp.MustCompile("ready"), 0, make(chan struct{}))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "ready")
	require.ErrorContains(t, err, log.Path())
}

func TestLog_Wait_exited(t *testing.T) {
	log := openTestLog(t)
	appendLog(t, log, "one\nready")

	done := make(chan struct{})
	close(done)

	// The partial last line is the final one.
	line, next, err := log.Wait(testContext(t), regexp.MustCompile("ready"), 0, done)
	require.NoError(t, err)
	require.Equal(t, "ready", line)

	_, _, err = log.Wait(testContext(t), regexp.MustCompile("ready"), next, done)
	require.ErrorContains(t, err, "the process has exited")
}

func TestLog_Wait_writtenBeforeExit(t *testing.T) {
	re := regexp.MustCompile("ready")
	ctx := testContext(t)

	for range 200 {
		log := openTestLog(t)
		done := make(chan struct{})
		written := make(chan error, 1)

		go func() {
			_, err := log.file.WriteString("one\nready\n")
			close(done)
			written <- err
		}()

		line, _, err := log.Wait(ctx, re, 0, done)
		require.NoError(t, err)
		require.Equal(t, "ready", line)
		require.NoError(t, <-written)
	}
}

func TestLog_Wait_missingFile(t *testing.T) {
	log := openTestLog(t)
	require.NoError(t, log.Close())
	require.NoError(t, os.Remove(log.Path()))

	_, _, err := log.Wait(testContext(t), regexp.MustCompile("ready"), 0, nil)
	require.ErrorIs(t, err, os.ErrNotExist)
}

package process

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"sync"
	"time"
)

const (
	// pollInterval is a delay between checks of a log for new lines.
	pollInterval = 10 * time.Millisecond
	// tailChunkSize is a size of a block that Tail reads from the end.
	tailChunkSize = 4096
)

// Log is an append-only log file shared by all runs of one instance. Its
// methods are safe for concurrent use. The ones that read the file open it by
// the path, so they work after Close too.
type Log struct {
	path string

	// mu serializes marks and protects the file from being closed while it is
	// passed to a process.
	mu   sync.Mutex
	file *os.File
}

// OpenLog creates the file if it does not exist and opens it for appending.
func OpenLog(path string) (*Log, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("failed to open a log: %w", err)
	}

	return &Log{path: path, file: file}, nil
}

// Path returns the path to the file.
func (l *Log) Path() string {
	return l.path
}

// Mark appends a line that separates runs of the instance. The text is written
// as is. If the previous run has left a partial last line, the mark still
// starts on a new one.
func (l *Log) Mark(text string) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	partial, err := l.endsWithPartialLine()
	if err != nil {
		return fmt.Errorf("failed to mark a log: %w", err)
	}

	line := text + "\n"
	if partial {
		line = "\n" + line
	}

	if _, err := l.file.WriteString(line); err != nil {
		return fmt.Errorf("failed to mark a log: %w", err)
	}

	return nil
}

// Size returns the current size of the file: a position for Wait.
func (l *Log) Size() (int64, error) {
	info, err := os.Stat(l.path)
	if err != nil {
		return 0, fmt.Errorf("failed to get a log size: %w", err)
	}

	return info.Size(), nil
}

// Tail returns up to n last lines, a partial last line included. It reads
// only the end of the file. The result has no trailing newline. It is empty if
// the file can't be read.
func (l *Log) Tail(n int) string {
	if n <= 0 {
		return ""
	}

	file, err := os.Open(l.path)
	if err != nil {
		return ""
	}
	defer func() { _ = file.Close() }()

	info, err := file.Stat()
	if err != nil {
		return ""
	}

	start, err := tailStart(file, info.Size(), n)
	if err != nil {
		return ""
	}

	data, err := io.ReadAll(io.NewSectionReader(file, start, info.Size()-start))
	if err != nil {
		return ""
	}

	return string(bytes.TrimSuffix(data, []byte("\n")))
}

// Wait waits for a complete line that matches re at or after the position
// from. It returns the line and the position after it. It fails when ctx is
// done, or when done is closed and the rest of the file has no match.
//
// The line is returned without the newline. If from is in the middle of a
// line, the rest of it is treated as a line. A partial last line is treated as
// a complete one after done is closed: nobody is going to finish it.
func (l *Log) Wait(ctx context.Context, re *regexp.Regexp, from int64,
	done <-chan struct{}) (line string, next int64, err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("failed to wait for %q in %s: %w", re, l.path, err)
		}
	}()

	file, err := os.Open(l.path)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = file.Close() }()

	if _, err := file.Seek(from, io.SeekStart); err != nil {
		return "", 0, err
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	var (
		reader  = bufio.NewReader(file)
		pending []byte
	)

	next = from

	for {
		// It must be checked before reading: everything the process has written
		// is in the file by the time done is closed.
		exited := isClosed(done)

		for {
			// The reader returns new data on the next call after io.EOF.
			part, err := reader.ReadBytes('\n')
			pending = append(pending, part...)

			if err != nil && !errors.Is(err, io.EOF) {
				return "", 0, err
			}

			if err != nil && (!exited || len(pending) == 0) {
				break
			}

			next += int64(len(pending))

			found := bytes.TrimSuffix(pending, []byte("\n"))
			if re.Match(found) {
				return string(found), next, nil
			}

			pending = pending[:0]

			// The file may grow faster than it is read.
			if ctx.Err() != nil {
				return "", 0, ctx.Err()
			}
		}

		if exited {
			return "", 0, errors.New("the process has exited")
		}

		select {
		case <-ctx.Done():
			return "", 0, ctx.Err()
		case <-done:
		case <-ticker.C:
		}
	}
}

// Close closes the file. A running process keeps writing to it.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if err := l.file.Close(); err != nil {
		return fmt.Errorf("failed to close a log: %w", err)
	}

	return nil
}

// withFile calls f with the file, which stays open during the call. It fails
// if the file is closed: os/exec would silently start a process without
// stdout and stderr.
func (l *Log) withFile(f func(file *os.File) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if _, err := l.file.Stat(); err != nil {
		return fmt.Errorf("failed to use a log: %w", err)
	}

	return f(l.file)
}

// endsWithPartialLine returns true if the last line has no newline.
func (l *Log) endsWithPartialLine() (bool, error) {
	file, err := os.Open(l.path)
	if err != nil {
		return false, err
	}
	defer func() { _ = file.Close() }()

	info, err := file.Stat()
	if err != nil {
		return false, err
	}

	if info.Size() == 0 {
		return false, nil
	}

	var last [1]byte
	if _, err := file.ReadAt(last[:], info.Size()-1); err != nil {
		return false, err
	}

	return last[0] != '\n', nil
}

// tailStart returns the position of the n-th line from the end of the first
// size bytes of the file.
func tailStart(file io.ReaderAt, size int64, n int) (int64, error) {
	buf := make([]byte, tailChunkSize)

	for end := size; end > 0; {
		start := max(end-tailChunkSize, 0)
		chunk := buf[:end-start]

		// The end of the chunk may be the end of the file.
		if _, err := file.ReadAt(chunk, start); err != nil && !errors.Is(err, io.EOF) {
			return 0, err
		}

		for i, char := range slices.Backward(chunk) {
			pos := start + int64(i)
			// The last byte does not separate lines.
			if char != '\n' || pos == size-1 {
				continue
			}

			n--
			if n == 0 {
				return pos + 1, nil
			}
		}

		end = start
	}

	return 0, nil
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

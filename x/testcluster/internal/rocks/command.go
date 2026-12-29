package rocks

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	// maxOutput limits the output in an error, in bytes. The end is kept.
	maxOutput = 8 << 10
	// outputDelay limits the wait for the end of the output after an exit of
	// a command: a background process may have inherited it.
	outputDelay = 3 * time.Second
	// lockInterval is the interval between attempts to get a lock.
	lockInterval = 50 * time.Millisecond
)

// run executes a command in the directory of the application and returns the
// end of its output. All the processes of the command are killed when the
// context is done.
func (a *app) run(ctx context.Context, path, name string, args ...string) (string, error) {
	var out tail

	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = a.Dir
	// The last value wins. The null device is used as stdin, so tt can't ask.
	cmd.Env = slices.Concat(a.env.environ, []string{"PATH=" + path})
	cmd.Stdout = &out
	cmd.Stderr = &out
	cmd.WaitDelay = outputDelay
	setGroup(cmd)

	err := cmd.Run()
	if errors.Is(err, exec.ErrWaitDelay) {
		// The command itself is successful.
		err = nil
	}
	if err != nil && ctx.Err() != nil {
		// It is more useful than "signal: killed".
		err = fmt.Errorf("interrupted: %w", ctx.Err())
	}

	return out.String(), err
}

// tail is a writer that keeps the end of the data.
type tail struct {
	data []byte
	cut  bool
}

func (t *tail) Write(data []byte) (int, error) {
	t.data = append(t.data, data...)
	if extra := len(t.data) - maxOutput; extra > 0 {
		t.data = append(t.data[:0], t.data[extra:]...)
		t.cut = true
	}

	return len(data), nil
}

func (t *tail) String() string {
	res := strings.TrimSpace(strings.ToValidUTF8(string(t.data), "?"))
	if t.cut {
		res = "..." + res
	}

	return res
}

// acquire takes an exclusive lock on the file and creates it if needed. The lock
// is released when the file is closed, including an exit of the process.
func acquire(ctx context.Context, path string) (*os.File, error) {
	for {
		if err := os.MkdirAll(filepath.Dir(path), dirPerm); err != nil {
			return nil, err
		}
		file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, filePerm)
		if err != nil {
			return nil, err
		}

		locked, err := tryLock(file)
		if err == nil && locked && isSame(file, path) {
			return file, nil
		}
		_ = file.Close()
		if err != nil {
			return nil, fmt.Errorf("lock %s: %w", path, err)
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(lockInterval):
		}
	}
}

// isSame tells whether the open file is still at the path. If .rocks was
// deleted, other processes lock a new file.
func isSame(file *os.File, path string) bool {
	opened, err := file.Stat()
	if err != nil {
		return false
	}
	current, err := os.Stat(path)

	return err == nil && os.SameFile(opened, current)
}

// Package test_helpers provides helpers for managing Tarantool process for testing purposes.
//
// Package introduces go helpers for starting a tarantool process and
// validating Tarantool version. Helpers are based on os/exec calls.
// Retries to connect test tarantool instance handled explicitly,
// see tarantool/go-tarantool/#136.
//
// Tarantool's instance Lua scripts use environment variables to configure
// box.cfg. Listen port is set in the end of script so it is possible to
// connect only if every other thing was set up already.
package test_helpers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tarantool/go-tarantool/v3"
)

type StartOpts struct {
	// Auth is an authentication method for a Tarantool instance.
	Auth tarantool.Auth

	// InitScript is a Lua script for tarantool to run on start.
	InitScript string

	// ConfigFile is a path to a configuration file for a Tarantool instance.
	// Required in pair with InstanceName.
	ConfigFile string

	// InstanceName is a name of an instance to run.
	// Required in pair with ConfigFile.
	InstanceName string

	// Listen is box.cfg listen parameter for tarantool.
	// Use this address to connect to tarantool after configuration.
	// https://www.tarantool.io/en/doc/latest/reference/configuration/#cfg-basic-listen
	Listen string

	// WorkDir is box.cfg work_dir parameter for a Tarantool instance:
	// a folder to store data files. If not specified, helpers create a
	// new temporary directory.
	// Folder must be unique for each Tarantool process used simultaneously.
	// https://www.tarantool.io/en/doc/latest/reference/configuration/#confval-work_dir
	WorkDir string

	// SslCertsDir is a path to a directory with SSL certificates. It will be
	// copied to the working directory.
	SslCertsDir string

	// WaitStart is a time to wait before starting to ping tarantool.
	WaitStart time.Duration

	// ConnectRetry is a count of retry attempts to ping tarantool. If the
	// value < 0 then there will be no ping tarantool at all.
	ConnectRetry int

	// RetryTimeout is a time between tarantool ping retries.
	RetryTimeout time.Duration

	// MemtxUseMvccEngine is flag to enable transactional
	// manager if set to true.
	MemtxUseMvccEngine bool

	// Dialer to check that connection established.
	Dialer tarantool.Dialer
}

type state struct {
	done    chan struct{}
	ret     error
	stopped bool
}

// TarantoolInstance is a data for instance graceful shutdown and cleanup.
type TarantoolInstance struct {
	// Cmd is a Tarantool command. Used to kill Tarantool process.
	//
	// Deprecated: Cmd field will be removed in the next major version.
	// Use `Wait()` and `Stop()` methods, instead of calling `Cmd.Process.Wait()` or
	// `Cmd.Process.Kill()` directly.
	Cmd *exec.Cmd

	// Options for restarting a tarantool instance.
	Opts StartOpts

	// Dialer to check that connection established.
	Dialer tarantool.Dialer

	st  chan state
	log *logTailBuffer
}

// T is a subset of testing.T interface used by test helpers.
// It allows test helpers to be used in example functions, benchmarks,
// and custom test frameworks. The standard *testing.T satisfies this
// interface, so existing code continues to work without changes.
type T interface {
	// Helper marks the calling function as a test helper function.
	Helper()
	// Errorf marks the test as a test failure.
	Errorf(format string, args ...any)
	// Fatalf marks the test as a test failure and stops its execution.
	Fatalf(format string, args ...any)
	// Skipf marks the test as skipped.
	Skipf(format string, args ...any)
	// FailNow marks the function as having failed and stops its execution.
	// It is required for github.com/stretchr/testify/require functions.
	FailNow()
}

// IsExit checks if Tarantool process was terminated.
func (t *TarantoolInstance) IsExit() bool {
	st := <-t.st
	t.st <- st

	select {
	case <-st.done:
	default:
		return false
	}

	return st.ret != nil
}

// isDone checks if Tarantool process was terminated regardless of its
// exit status.
func (t *TarantoolInstance) isDone() bool {
	st := <-t.st
	t.st <- st

	select {
	case <-st.done:
		return true
	default:
		return false
	}
}

// waitDone waits for the termination of the Tarantool process for at most
// timeout. It reports whether the process was terminated.
func (t *TarantoolInstance) waitDone(timeout time.Duration) bool {
	st := <-t.st
	t.st <- st

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-st.done:
		return true
	case <-timer.C:
		return false
	}
}

func (t *TarantoolInstance) result() error {
	st := <-t.st
	t.st <- st

	select {
	case <-st.done:
	default:
		return nil
	}

	return st.ret
}

func (t *TarantoolInstance) checkDone() {
	ret := t.Cmd.Wait()

	st := <-t.st

	st.ret = ret
	close(st.done)

	t.st <- st

	if !st.stopped {
		log.Printf("Tarantool %q was unexpectedly terminated: %v", t.Opts.Listen, t.result())
	}
}

// Wait waits until Tarantool process is terminated.
// Returns error as process result status.
func (t *TarantoolInstance) Wait() error {
	st := <-t.st
	t.st <- st

	<-st.done
	t.Cmd.Process = nil

	st = <-t.st
	t.st <- st

	return st.ret
}

// Stop terminates Tarantool process and waits until it exit.
// It is a no-op for a nil instance.
func (t *TarantoolInstance) Stop() error {
	if t == nil {
		return nil
	}

	st := <-t.st
	st.stopped = true
	t.st <- st

	if t.isDone() {
		return nil
	}
	if t.Cmd != nil && t.Cmd.Process != nil {
		if err := t.Cmd.Process.Kill(); err != nil && !t.isDone() {
			return fmt.Errorf("failed to kill tarantool %q (pid %d), got %w",
				t.Opts.Listen, t.Cmd.Process.Pid, err)
		}
		_ = t.Wait()
	}
	return nil
}

// Signal sends a signal to the Tarantool instance.
func (t *TarantoolInstance) Signal(sig os.Signal) error {
	return t.Cmd.Process.Signal(sig)
}

// LogTail returns the tail of the spawned tarantool's combined
// stdout/stderr captured since the process was started — up to
// the last 50 lines. Includes a partial trailing line if the
// process did not flush a newline. Empty if no output was captured.
func (t *TarantoolInstance) LogTail() string {
	if t == nil || t.log == nil {
		return ""
	}
	return t.log.Tail()
}

func isReady(dialer tarantool.Dialer, opts *tarantool.Opts) error {
	var err error
	var conn *tarantool.Connection

	ctx, cancel := GetConnectContext()
	defer cancel()
	conn, err = tarantool.Connect(ctx, dialer, *opts)
	if err != nil {
		return err
	}
	if conn == nil {
		return errors.New("connection is nil after connect")
	}
	defer func() { _ = conn.Close() }()

	_, err = conn.Do(tarantool.NewPingRequest()).Get()
	if err != nil {
		return err
	}

	return nil
}

var (
	// Used to extract Tarantool version (major.minor.patch).
	tarantoolVersionRegexp *regexp.Regexp
)

func init() {
	tarantoolVersionRegexp = regexp.MustCompile(`Tarantool (Enterprise )?(\d+)\.(\d+)\.(\d+).*`)
}

// atoiUint64 parses string to uint64.
func atoiUint64(str string) (uint64, error) {
	res, err := strconv.ParseUint(str, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("cast to number error (%w)", err)
	}
	return res, nil
}

func getTarantoolExec() string {
	if tar_bin := os.Getenv("TARANTOOL_BIN"); tar_bin != "" {
		return tar_bin
	}
	return "tarantool"
}

// IsTarantoolVersionLess checks if tarantool version is less
// than passed <major.minor.patch>. Returns error if failed
// to extract version.
func IsTarantoolVersionLess(majorMin uint64, minorMin uint64, patchMin uint64) (bool, error) {
	var major, minor, patch uint64

	var (
		out        []byte
		err        error
		skipErrors = []string{
			"bad file descriptor",
			"broken pipe",
		}
	)

	// The loop helps to skip some known errors on the version check and try
	// again. For unknown reason the errors sometimes happen on CI.
	for range 10 {
		out, err = exec.Command(getTarantoolExec(), "--version").Output()

		if len(out) > 0 {
			if err == nil {
				break
			}

			shouldRetry := slices.ContainsFunc(skipErrors, func(e string) bool {
				return strings.Contains(err.Error(), e)
			})

			if !shouldRetry {
				break
			}
		}

		time.Sleep(time.Second)
	}

	if err != nil {
		return true, err
	}

	parsed := tarantoolVersionRegexp.FindStringSubmatch(string(out))

	if parsed == nil {
		return true, fmt.Errorf("failed to parse output %q", out)
	}

	if major, err = atoiUint64(parsed[2]); err != nil {
		return true, fmt.Errorf("failed to parse major from output %q: %w", out, err)
	}

	if minor, err = atoiUint64(parsed[3]); err != nil {
		return true, fmt.Errorf("failed to parse minor from output %q: %w", out, err)
	}

	if patch, err = atoiUint64(parsed[4]); err != nil {
		return true, fmt.Errorf("failed to parse patch from output %q: %w", out, err)
	}

	switch {
	case major != majorMin:
		return major < majorMin, nil
	case minor != minorMin:
		return minor < minorMin, nil
	default:
		return patch < patchMin, nil
	}
}

// IsTarantoolEE checks if Tarantool is Enterprise edition.
func IsTarantoolEE() (bool, error) {
	out, err := exec.Command(getTarantoolExec(), "--version").Output()
	if err != nil {
		return true, err
	}

	parsed := tarantoolVersionRegexp.FindStringSubmatch(string(out))
	if parsed == nil {
		return true, fmt.Errorf("failed to parse output %q", out)
	}

	return parsed[1] != "", nil
}

// RestartTarantool restarts a tarantool instance for tests
// with specifies parameters (refer to StartOpts)
// which were specified in inst parameter.
// inst is a tarantool instance that was started by
// StartTarantool. Rewrites inst.Cmd.Process to stop
// instance with StopTarantool.
// Process must be stopped with StopTarantool.
func RestartTarantool(inst *TarantoolInstance) error {
	if inst == nil || inst.Cmd == nil {
		return fmt.Errorf("failed to restart Tarantool: no instance to restart")
	}

	startedInst, err := StartTarantool(inst.Opts)
	if err != nil {
		return err
	}

	inst.Cmd.Process = startedInst.Cmd.Process
	inst.st = startedInst.st
	inst.log = startedInst.log

	return nil
}

func removeByMask(dir string, masks ...string) error {
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if d.IsDir() {
			return nil
		}

		for _, mask := range masks {
			if ok, err := filepath.Match(mask, d.Name()); err != nil {
				return err
			} else if ok {
				if err = os.Remove(path); err != nil {
					return err
				}
			}
		}
		return nil
	})

	if err != nil {
		return err
	}
	return nil
}

func prepareDir(workDir string) (string, error) {
	if workDir == "" {
		dir, err := os.MkdirTemp("", "work_dir")
		if err != nil {
			return "", err
		}
		return dir, nil
	}
	// Create work_dir.
	err := os.MkdirAll(workDir, 0755)
	if err != nil {
		return "", err
	}

	// Clean up existing work_dir.
	err = removeByMask(workDir, "*.snap", "*.xlog")
	if err != nil {
		return "", err
	}
	return workDir, nil
}

// StartTarantool starts a tarantool instance for tests
// with specifies parameters (refer to StartOpts).
// Process must be stopped with StopTarantool.
func StartTarantool(startOpts StartOpts) (*TarantoolInstance, error) {
	// Prepare tarantool command.
	inst := &TarantoolInstance{
		st:  make(chan state, 1),
		log: newLogTailBuffer(logTailLines),
	}
	init := state{
		done: make(chan struct{}),
	}
	inst.st <- init

	var err error
	inst.Dialer = startOpts.Dialer
	startOpts.WorkDir, err = prepareDir(startOpts.WorkDir)
	if err != nil {
		return inst, fmt.Errorf("failed to prepare working dir %q: %w", startOpts.WorkDir, err)
	}

	args := []string{}
	if startOpts.InitScript != "" {
		if !filepath.IsAbs(startOpts.InitScript) {
			cwd, err := os.Getwd()
			if err != nil {
				return inst, fmt.Errorf("failed to get current working directory: %w", err)
			}
			startOpts.InitScript = filepath.Join(cwd, startOpts.InitScript)
		}
		args = append(args, startOpts.InitScript)
	}
	if startOpts.ConfigFile != "" && startOpts.InstanceName != "" {
		args = append(args, "--config", startOpts.ConfigFile)
		args = append(args, "--name", startOpts.InstanceName)
	}
	inst.Cmd = commandKillOnExit(getTarantoolExec(), args...)
	inst.Cmd.Dir = startOpts.WorkDir
	inst.Cmd.Stdout = inst.log
	inst.Cmd.Stderr = inst.log

	inst.Cmd.Env = append(
		os.Environ(),
		fmt.Sprintf("TEST_TNT_WORK_DIR=%s", startOpts.WorkDir),
		fmt.Sprintf("TEST_TNT_LISTEN=%s", startOpts.Listen),
		fmt.Sprintf("TEST_TNT_MEMTX_USE_MVCC_ENGINE=%t", startOpts.MemtxUseMvccEngine),
		fmt.Sprintf("TEST_TNT_AUTH_TYPE=%s", startOpts.Auth),
	)

	// Copy SSL certificates.
	if startOpts.SslCertsDir != "" {
		err = copySslCerts(startOpts.WorkDir, startOpts.SslCertsDir)
		if err != nil {
			return inst, err
		}
	}

	// Options for restarting tarantool instance.
	inst.Opts = startOpts

	// Start tarantool.
	err = inst.Cmd.Start()
	if err != nil {
		return inst, err
	}

	// Try to connect and ping tarantool.
	// Using reconnect opts do not help on Connect,
	// see https://github.com/tarantool/go-tarantool/issues/136
	time.Sleep(startOpts.WaitStart)

	go inst.checkDone()

	opts := tarantool.Opts{
		Timeout:    500 * time.Millisecond,
		SkipSchema: true,
	}

	var i int
	for i = 0; i <= startOpts.ConnectRetry; i++ {
		err = isReady(inst.Dialer, &opts)

		// Both connect and ping is ok.
		if err == nil {
			break
		}

		// The wait ends as soon as the process exits: there is no reason to
		// retry then.
		if i == startOpts.ConnectRetry || inst.waitDone(startOpts.RetryTimeout) {
			break
		}
	}

	if inst.isDone() {
		runErr := inst.result()
		if runErr == nil {
			runErr = errors.New("exit status 0")
		}
		StopTarantool(inst)
		return nil, fmt.Errorf("unexpected terminated Tarantool %q: %w%s",
			inst.Opts.Listen, runErr, formatLogTail(inst.log))
	}

	if err != nil {
		StopTarantool(inst)
		return nil, fmt.Errorf("failed to connect Tarantool %q: %w%s",
			inst.Opts.Listen, err, formatLogTail(inst.log))
	}

	return inst, nil
}

// StopTarantool stops a tarantool instance started
// with StartTarantool. Waits until any resources
// associated with the process is released. If something went wrong, fails.
// It is a no-op for a nil instance.
func StopTarantool(inst *TarantoolInstance) {
	if inst == nil {
		return
	}

	err := inst.Stop()
	if err != nil {
		log.Fatal(err)
	}
}

// StopTarantoolWithCleanup stops a tarantool instance started
// with StartTarantool. Waits until any resources
// associated with the process is released.
// Cleans work directory after stop. If something went wrong, fails.
// It is a no-op for a nil instance.
func StopTarantoolWithCleanup(inst *TarantoolInstance) {
	if inst == nil {
		return
	}

	StopTarantool(inst)

	if inst.Opts.WorkDir != "" {
		if err := os.RemoveAll(inst.Opts.WorkDir); err != nil {
			log.Fatalf("Failed to clean work directory, got %s", err)
		}
	}
}

func copySslCerts(dst string, sslCertsDir string) (err error) {
	dstCertPath := filepath.Join(dst, sslCertsDir)
	if err = os.Mkdir(dstCertPath, 0755); err != nil {
		return
	}
	if err = copyDirectoryFiles(sslCertsDir, dstCertPath); err != nil {
		return
	}
	return
}

func copyDirectoryFiles(scrDir, dest string) error {
	entries, err := os.ReadDir(scrDir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		sourcePath := filepath.Join(scrDir, entry.Name())
		destPath := filepath.Join(dest, entry.Name())
		_, err := os.Stat(sourcePath)
		if err != nil {
			return err
		}

		if err := copyFile(sourcePath, destPath); err != nil {
			return err
		}

		info, err := entry.Info()
		if err != nil {
			return err
		}

		if err := os.Chmod(destPath, info.Mode()); err != nil {
			return err
		}
	}
	return nil
}

func copyFile(srcFile, dstFile string) error {
	out, err := os.Create(dstFile)
	if err != nil {
		return err
	}

	defer func() { _ = out.Close() }()

	in, err := os.Open(srcFile)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()

	_, err = io.Copy(out, in)
	if err != nil {
		return err
	}

	return nil
}

// ConvertUint64 converts an interface value to uint64. The msgpack.v5
// decodes different uint types depending on value, this function helps
// to unify a result.
func ConvertUint64(v any) (result uint64, err error) {
	switch v := v.(type) {
	case uint:
		result = uint64(v)
	case uint8:
		result = uint64(v)
	case uint16:
		result = uint64(v)
	case uint32:
		result = uint64(v)
	case uint64:
		result = v
	case int:
		result = uint64(v)
	case int8:
		result = uint64(v)
	case int16:
		result = uint64(v)
	case int32:
		result = uint64(v)
	case int64:
		result = uint64(v)
	default:
		err = fmt.Errorf("non-number value %T", v)
	}
	return
}

func GetConnectContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), time.Second)
}

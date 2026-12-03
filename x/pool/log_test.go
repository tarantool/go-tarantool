package pool

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
)

// logRecord is a captured log record with its attributes without groups.
type logRecord struct {
	level slog.Level
	msg   string
	attrs map[string]any
}

// logCapture is a slog.Handler that keeps records for checks.
type logCapture struct {
	mu      sync.Mutex
	records []logRecord
}

func (c *logCapture) Enabled(context.Context, slog.Level) bool { return true }

func (c *logCapture) Handle(_ context.Context, r slog.Record) error {
	rec := logRecord{level: r.Level, msg: r.Message, attrs: map[string]any{}}
	r.Attrs(func(a slog.Attr) bool {
		rec.attrs[a.Key] = a.Value.Any()
		return true
	})
	c.mu.Lock()
	c.records = append(c.records, rec)
	c.mu.Unlock()
	return nil
}

func (c *logCapture) WithAttrs([]slog.Attr) slog.Handler { return c }

func (c *logCapture) WithGroup(string) slog.Handler { return c }

// find returns the records with the message.
func (c *logCapture) find(msg string) []logRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []logRecord
	for _, r := range c.records {
		if r.msg == msg {
			out = append(out, r)
		}
	}
	return out
}

// wait waits for a record with the message and returns the first one.
func (c *logCapture) wait(t *testing.T, msg string) logRecord {
	t.Helper()
	var rec logRecord
	require.Eventually(t, func() bool {
		recs := c.find(msg)
		if len(recs) == 0 {
			return false
		}
		rec = recs[0]
		return true
	}, 5*time.Second, time.Millisecond, "no %q in the log", msg)
	return rec
}

func newLoggedPool(t *testing.T, d *scriptedDetector, opts Opts[zone],
	names ...string) (*Pool[zone], *logCapture) {
	t.Helper()
	logs := &logCapture{}
	opts.Logger = slog.New(logs)
	return newSilentPool(t, d, opts, names...), logs
}

func TestLog_FirstConnectionIsDebug(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster})
	_, logs := newLoggedPool(t, d, testOpts(), "a")

	rec := logs.wait(t, LogMsgInstanceReady)
	assert.Equal(t, slog.LevelDebug, rec.level)
	assert.Equal(t, "a", rec.attrs[LogKeyInstance])
	assert.Equal(t, "a", rec.attrs[LogKeyAddress])
	assert.Equal(t, "master", rec.attrs[LogKeyRole])
	assert.Empty(t, logs.find(LogMsgInstanceRecovered))
}

// An outage is logged as a pair of records: the operator sees when it began
// and when it ended.
func TestLog_DownAndRecovered(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster})
	p, logs := newLoggedPool(t, d, testOpts(), "a")

	require.NoError(t, connOf(p, "a").Close())

	down := logs.wait(t, LogMsgInstanceDown)
	assert.Equal(t, slog.LevelWarn, down.level)
	assert.Equal(t, "a", down.attrs[LogKeyInstance])
	assert.Equal(t, "a", down.attrs[LogKeyAddress])
	assert.NotNil(t, down.attrs[LogKeyError])

	rec := logs.wait(t, LogMsgInstanceRecovered)
	assert.Equal(t, slog.LevelInfo, rec.level)
	assert.Equal(t, "a", rec.attrs[LogKeyInstance])
	assert.Equal(t, "master", rec.attrs[LogKeyRole])
	assert.Positive(t, rec.attrs[LogKeyDowntime])
	assert.Equal(t, uint64(1), rec.attrs[LogKeyFailures])
}

func TestLog_RoleChanged(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster})
	_, logs := newLoggedPool(t, d, testOpts(), "a")

	d.push("a", RoleReplica)

	rec := logs.wait(t, LogMsgRoleChanged)
	assert.Equal(t, slog.LevelInfo, rec.level)
	assert.Equal(t, "a", rec.attrs[LogKeyInstance])
	assert.Equal(t, "replica", rec.attrs[LogKeyRole])
	assert.Equal(t, "master", rec.attrs[LogKeyOldRole])
}

func TestLog_MultipleMasters(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster, "b": RoleReplica})
	opts := testOpts()
	opts.MultipleMasters = MultiMasterReject
	_, logs := newLoggedPool(t, d, opts, "a", "b")
	assert.Empty(t, logs.find(LogMsgMultipleMasters))

	d.push("b", RoleMaster)
	rec := logs.wait(t, LogMsgMultipleMasters)
	assert.Equal(t, slog.LevelWarn, rec.level)
	assert.Equal(t, []string{"a", "b"}, rec.attrs[LogKeyMasters])
	assert.Equal(t, "reject", rec.attrs[LogKeyPolicy])

	d.push("a", RoleReplica)
	rec = logs.wait(t, LogMsgMultipleMastersResolved)
	assert.Equal(t, slog.LevelInfo, rec.level)
	assert.Equal(t, []string{"b"}, rec.attrs[LogKeyMasters])
	assert.Len(t, logs.find(LogMsgMultipleMasters), 1, "logged once")
}

func TestLog_Lifecycle(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster, "b": RoleReplica})
	p, logs := newLoggedPool(t, d, testOpts(), "a")
	assert.Empty(t, logs.find(LogMsgInstanceAdded), "instances of New are not logged")

	require.NoError(t, p.Add(silentInstance("b")))
	assert.Equal(t, "b", logs.wait(t, LogMsgInstanceAdded).attrs[LogKeyInstance])
	require.NoError(t, p.Remove(waitCtx(t), "b"))
	assert.Equal(t, "b", logs.wait(t, LogMsgInstanceRemoved).attrs[LogKeyInstance])

	require.NoError(t, p.Deactivate(waitCtx(t)))
	logs.wait(t, LogMsgPoolDeactivated)
	require.NoError(t, p.Activate(waitCtx(t)))
	logs.wait(t, LogMsgPoolActivated)
	assert.Empty(t, logs.find(LogMsgInstanceDown), "parking is not an outage")

	require.NoError(t, p.Close())
	rec := logs.wait(t, LogMsgPoolClosed)
	assert.Equal(t, false, rec.attrs[LogKeyGraceful])
	assert.Len(t, logs.find(LogMsgPoolClosed), 1)
	assert.False(t, slices.ContainsFunc(logs.find(LogMsgInstanceDown), func(r logRecord) bool {
		return r.attrs[LogKeyInstance] == "a"
	}), "a closed pool is not an outage")
}

// The log of a closed connection has the reason of the close.
func TestLog_DownHasCause(t *testing.T) {
	d := newScriptedDetector(map[string]Role{"a": RoleMaster})
	p, logs := newLoggedPool(t, d, testOpts(), "a")

	require.NoError(t, connOf(p, "a").Close())

	rec := logs.wait(t, LogMsgInstanceDown)
	err, ok := rec.attrs[LogKeyError].(error)
	require.True(t, ok)
	require.ErrorIs(t, err, errConnectionClosed)
	require.ErrorIs(t, err, tarantool.ErrConnectionClosed, "the reason from the connection")
}

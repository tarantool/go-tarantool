package pool

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3"
)

func TestNew_Validation(t *testing.T) {
	d := newGateDialer()

	_, err := New(Opts[zone]{}, Instance[zone]{Name: "a", Dialer: d},
		Instance[zone]{Name: "a", Dialer: d})
	require.ErrorIs(t, err, ErrInstanceExists)

	_, err = New(Opts[zone]{}, Instance[zone]{Name: "a", Dialer: d,
		Opts: tarantool.Opts{Reconnect: time.Second}})
	require.ErrorIs(t, err, ErrInvalidInstance)

	_, err = New(Opts[zone]{}, Instance[zone]{Name: "", Dialer: d})
	require.ErrorIs(t, err, ErrInvalidInstance)
}

func TestPool_ConnectingUntilFirstAttempt(t *testing.T) {
	p, d := newTestPool(t, "a", "b")

	// New does not block on the network.
	sum := p.Summary()
	assert.Equal(t, 2, sum.Total)
	assert.Equal(t, 2, sum.Connecting)
	assert.False(t, AllSettled(p.Instances()))
	assert.False(t, p.IsReady(ModeAny))

	events := &eventLog{}
	cancel := p.Subscribe(events.add)
	defer cancel()

	d.open()
	require.NoError(t, p.WaitFor(waitCtx(t), AllSettled[zone]))

	sum = p.Summary()
	assert.Equal(t, 2, sum.Down)
	assert.Equal(t, 0, sum.Ready)

	st, ok := p.Instance("a")
	require.True(t, ok)
	assert.Equal(t, HealthDown, st.Health)
	require.ErrorIs(t, st.Err, errDial)
	assert.GreaterOrEqual(t, st.Attempts, uint64(1))
	assert.GreaterOrEqual(t, st.Failures, uint32(1))
	assert.True(t, st.ConnectedAt.IsZero())

	assert.Eventually(t, func() bool { return events.has("a", EventDown) },
		time.Second, 10*time.Millisecond)
}

func TestPool_RequestsWithoutReadyInstances(t *testing.T) {
	p, d := newTestPool(t, "a")
	d.open()
	require.NoError(t, p.WaitFor(waitCtx(t), AllSettled[zone]))

	req := tarantool.NewPingRequest()

	_, err := p.Do(req, ModeAny).Get()
	require.ErrorIs(t, err, ErrNoInstance)

	_, err = p.DoOn(req, "a").Get()
	require.ErrorIs(t, err, ErrInstanceNotReady)

	_, err = p.DoOn(req, "unknown").Get()
	require.ErrorIs(t, err, ErrUnknownInstance)

	_, err = p.Doer(Route{Mode: ModeRW}).Do(req).Get()
	require.ErrorIs(t, err, ErrNoInstance)

	_, err = p.NewStream(Route{Mode: ModeAny})
	require.ErrorIs(t, err, ErrNoInstance)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, p.WaitReady(ctx, ModeRW), context.DeadlineExceeded)
}

func TestPool_Composition(t *testing.T) {
	p, d := newTestPool(t, "a")
	d.open()

	events := &eventLog{}
	cancel := p.Subscribe(events.add)
	defer cancel()

	require.NoError(t, p.Add(Instance[zone]{Name: "b", Dialer: d}))
	require.ErrorIs(t, p.Add(Instance[zone]{Name: "b", Dialer: d}), ErrInstanceExists)

	require.NoError(t, p.UpdateMeta("b", zone{DC: "dc2"}))
	st, ok := p.Instance("b")
	require.True(t, ok)
	assert.Equal(t, "dc2", st.Meta.DC)
	require.ErrorIs(t, p.UpdateMeta("x", zone{}), ErrUnknownInstance)

	require.NoError(t, p.Remove(waitCtx(t), "a"))
	_, ok = p.Instance("a")
	assert.False(t, ok)
	require.ErrorIs(t, p.Remove(waitCtx(t), "a"), ErrUnknownInstance)

	require.NoError(t, p.Reconcile(waitCtx(t), []Instance[zone]{
		{Name: "b", Dialer: d, Meta: zone{DC: "dc3"}},
		{Name: "c", Dialer: d},
	}, nil))
	var names []string
	for st := range p.Instances() {
		names = append(names, st.Name)
	}
	assert.Equal(t, []string{"b", "c"}, names, "instances are sorted by name")
	st, _ = p.Instance("b")
	assert.Equal(t, "dc3", st.Meta.DC)

	assert.Eventually(t, func() bool {
		return events.has("b", EventAdded) && events.has("b", EventMetaChanged) &&
			events.has("a", EventRemoved) && events.has("c", EventAdded)
	}, time.Second, 10*time.Millisecond)
}

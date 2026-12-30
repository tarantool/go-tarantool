package testcluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/bootscript"
	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
)

// Condition is a state of the cluster to wait for. It is called repeatedly
// until it returns nil, and an error tells what is missing. It must return
// when ctx is done.
type Condition func(ctx context.Context, c *Cluster) error

// readyCode returns a reason why the instance is not ready or nil. The first
// argument is true for BackendConfig, the second one describes the other
// instances of the replicaset.
//
// An instance may be configured not to connect to some of the peers, so
// an upstream is required only for the ones from box.cfg.replication.
//
//nolint:dupword // It is Lua.
const readyCode = `
local is_config, peers = ...

if is_config then
    local info = require('config'):info()
    if info.status ~= 'ready' and info.status ~= 'check_warnings' then
        local reason = ('config:info().status is %q'):format(info.status)
        for _, alert in ipairs(info.alerts or {}) do
            reason = ('%s, %s: %s'):format(reason, alert.type, alert.message)
        end
        return reason
    end
elseif rawget(_G, '` + bootscript.ReadyGlobal + `') ~= true then
    return 'the script of the instance has not finished'
end

if box.info.status ~= 'running' then
    return ('box.info.status is %q'):format(box.info.status)
end

local uris = box.cfg.replication or {}
if type(uris) ~= 'table' or uris.uri ~= nil then
    uris = {uris}
end

local function is_configured(peer)
    for _, uri in ipairs(uris) do
        if type(uri) == 'table' then
            uri = uri.uri or uri[1]
        end
        if tostring(uri):find(peer.socket, 1, true) ~= nil then
            return true
        end
    end
    return false
end

local known = {}
for _, peer in ipairs(peers) do
    known[peer.uuid] = peer

    local found = false
    for _, replica in pairs(box.info.replication) do
        found = found or replica.uuid == peer.uuid and replica.upstream ~= nil
    end
    if peer.serving and not found and is_configured(peer) then
        return ('there is no upstream to %s'):format(peer.name)
    end
end

for _, replica in pairs(box.info.replication) do
    local peer = known[replica.uuid] or {name = replica.uuid, serving = true}
    local upstream = replica.upstream
    if peer.serving and upstream ~= nil and upstream.status ~= 'follow' then
        return ('the upstream to %s is in the state %q: %s'):format(
            peer.name, upstream.status, upstream.message or 'no message')
    end
end
`

// ready checks the default readiness of one instance.
func (i *Instance) ready(ctx context.Context) error {
	peers := []any{}
	for _, peer := range i.cluster.peers(i) {
		peers = append(peers, map[string]any{
			"name":    peer.name,
			"uuid":    topology.InstanceUUID(peer.name),
			"socket":  peer.paths.Socket,
			"serving": peer.isServing(),
		})
	}

	return i.evalReason(ctx, readyCode, i.cluster.backend == BackendConfig, peers)
}

// ask is evalTyped for conditions. It fails as soon as the test stops or pauses
// the instance: a paused one would never answer, and conditions skip it.
func (i *Instance) ask(ctx context.Context, res any, code string, args ...any) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	interrupted := make(chan struct{})
	go func() {
		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()

		for i.currentState() == stateRunning {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
		close(interrupted)
		cancel()
	}()

	err := i.evalTyped(ctx, res, code, args...)
	select {
	case <-interrupted:
		return fmt.Errorf("instance %s is %s", i.name, i.currentState())
	default:
		return err
	}
}

// evalReason runs a code that returns a reason why a condition is not met.
func (i *Instance) evalReason(ctx context.Context, code string, args ...any) error {
	var res []any
	if err := i.ask(ctx, &res, code, args...); err != nil {
		return err
	}

	if len(res) > 0 && res[0] != nil {
		return fmt.Errorf("instance %s: %v", i.name, res[0])
	}

	return nil
}

// running returns the instances that are not stopped or paused. The ones that
// have exited on their own are included.
func running(instances []*Instance) ([]*Instance, error) {
	var res []*Instance
	for _, i := range instances {
		if i.currentState() == stateRunning {
			res = append(res, i)
		}
	}

	if len(res) == 0 {
		return nil, errors.New("there are no running instances")
	}

	return res, nil
}

// healthy is the default readiness of all the running instances.
func healthy(ctx context.Context, c *Cluster) error {
	instances, err := running(c.instances)
	if err != nil {
		return err
	}

	return forEach(instances, func(_ int, i *Instance) error {
		return i.ready(ctx)
	})
}

// funcExistsCode looks for a function in the same places as IPROTO_CALL does.
// A function in the schema may have no body: it is a record for privileges.
//
//nolint:dupword // It is Lua.
const funcExistsCode = `
local name = ...

local func = box.space._vfunc.index.name:get(name)
if func ~= nil and (func.language ~= 'LUA' or (func.body or '') ~= '') then
    return
end

local value = _G
for part in name:gmatch('[^.]+') do
    if type(value) ~= 'table' then
        value = nil
        break
    end
    -- A strict mode forbids to read an undefined global variable.
    if value == _G then
        value = rawget(value, part)
    else
        value = value[part]
    end
end

local meta = type(value) == 'table' and getmetatable(value)
if type(value) ~= 'function' and not (type(meta) == 'table' and meta.__call) then
    return ('there is no function %s'):format(name)
end
`

// FuncExists waits until a function can be called on all the running
// instances. It is a global Lua function, or a field of a table if the name has
// dots, or a function with a body from box.schema.func.
func FuncExists(name string) Condition {
	return func(ctx context.Context, c *Cluster) error {
		instances, err := running(c.instances)
		if err != nil {
			return err
		}

		return forEach(instances, func(_ int, i *Instance) error {
			return i.evalReason(ctx, funcExistsCode, name)
		})
	}
}

// LeaderIs waits until an instance is writable and the other running
// instances of the replicaset are not.
func LeaderIs(replicaset, instance string) Condition {
	return func(ctx context.Context, c *Cluster) error {
		members, err := c.replicaset(replicaset)
		if err != nil {
			return &permanentError{err}
		}

		leader, err := c.find(instance)
		if err != nil {
			return &permanentError{err}
		}

		if err := leader.checkReadOnly(ctx, false); err != nil {
			return err
		}

		others, err := running(members)
		if err != nil {
			return err
		}

		return forEach(others, func(_ int, i *Instance) error {
			if i == leader {
				return nil
			}
			return i.checkReadOnly(ctx, true)
		})
	}
}

func (i *Instance) checkReadOnly(ctx context.Context, want bool) error {
	if state := i.currentState(); state != stateRunning {
		return fmt.Errorf("instance %s is %s", i.name, state)
	}

	return i.evalReason(ctx, `
        local want = ...
        if box.info.ro ~= want then
            return want and 'it is writable' or
                ('it is read-only: %s'):format(box.info.ro_reason or 'no reason')
        end
    `, want)
}

// vclock is a set of pairs of a replica identifier and an LSN.
type vclock map[uint32]uint64

// position is a state of the replication on an instance.
type position struct {
	_msgpack struct{} `msgpack:",asArray"` //nolint:unused

	ReadOnly bool
	Vclock   [][2]uint64
}

// positionCode skips the zero component: it counts changes that are not
// replicated.
//
//nolint:dupword // It is Lua.
const positionCode = `
local vclock = {}
for id, lsn in pairs(box.info.vclock) do
    if id ~= 0 then
        table.insert(vclock, {id, lsn})
    end
end
return box.info.ro, vclock
`

// Synced waits until all the running instances of the replicaset have applied
// everything that its writable instance had written by the beginning of the
// wait. Later changes are not awaited. The leader may stop after that.
func Synced(replicaset string) Condition {
	return func(ctx context.Context, c *Cluster) error {
		members, err := c.replicaset(replicaset)
		if err != nil {
			return &permanentError{err}
		}

		instances, err := running(members)
		if err != nil {
			return err
		}

		positions := make([]position, len(instances))
		err = forEach(instances, func(idx int, i *Instance) error {
			return i.ask(ctx, &positions[idx], positionCode)
		})
		if err != nil {
			return err
		}

		target, err := syncTarget(ctx, replicaset, positions)
		if err != nil {
			return err
		}

		for idx, i := range instances {
			if err := positions[idx].reached(target); err != nil {
				return fmt.Errorf("instance %s: %w", i.name, err)
			}
		}

		return nil
	}
}

// syncTarget returns a vclock to reach. It is remembered till the end of the
// wait, so a condition can be used in several ones.
func syncTarget(ctx context.Context, replicaset string, positions []position) (vclock, error) {
	state, ok := ctx.Value(waitStateKey{}).(*waitState)
	if !ok { // The condition is called directly.
		return leaderVclock(replicaset, positions)
	}

	state.mu.Lock()
	defer state.mu.Unlock()

	if target, ok := state.targets[replicaset]; ok {
		return target, nil
	}

	target, err := leaderVclock(replicaset, positions)
	if err != nil {
		return nil, err
	}
	state.targets[replicaset] = target

	return target, nil
}

// leaderVclock returns a vclock of the writable instance. If there are several
// ones, it has the changes of all of them.
func leaderVclock(replicaset string, positions []position) (vclock, error) {
	writable := slices.DeleteFunc(slices.Clone(positions), func(pos position) bool {
		return pos.ReadOnly
	})
	if len(writable) == 0 {
		return nil, fmt.Errorf("replicaset %s has no writable running instance", replicaset)
	}

	return mergeVclocks(writable), nil
}

// mergeVclocks returns a vclock with the changes of all the instances.
func mergeVclocks(positions []position) vclock {
	res := vclock{}
	for _, pos := range positions {
		for _, item := range pos.Vclock {
			id := uint32(item[0])
			res[id] = max(res[id], item[1])
		}
	}

	return res
}

func (p position) reached(target vclock) error {
	reached := vclock{}
	for _, item := range p.Vclock {
		reached[uint32(item[0])] = item[1]
	}

	for id, lsn := range target {
		if reached[id] < lsn {
			return fmt.Errorf("the vclock has LSN %d of replica %d, the leader had %d",
				reached[id], id, lsn)
		}
	}

	return nil
}

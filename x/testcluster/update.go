package testcluster

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/bootscript"
	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
)

// ErrUnsupported is matched by the errors of Cluster.Update about a mutation
// that the backend of the cluster is not able to apply.
var ErrUnsupported = errors.New("the update is not supported")

func (s settings) clone() (settings, error) {
	config, err := normalize(s.config)
	if err != nil {
		return settings{}, err
	}

	return settings{config: config, replicasets: slices.Clone(s.replicasets)}, nil
}

// Mutation is a change of a running cluster for Cluster.Update.
type Mutation struct {
	text  string
	apply func(c *Cluster, s *settings) error
}

// SetLeader makes another running instance of a replicaset writable. It works
// with both backends, but not with an election, a failover other than "manual"
// or InitScript: the cluster does not choose the leader there.
//
// An instance that has written to a synchronous space after box.ctl.promote()
// owns the queue of synchronous transactions, and nobody else can write. Then
// Update fails until box.ctl.demote() is called on that instance.
func SetLeader(replicaset, instance string) Mutation {
	return Mutation{
		text: fmt.Sprintf("SetLeader(%q, %q)", replicaset, instance),
		apply: func(c *Cluster, s *settings) error {
			if c.initScript {
				return fmt.Errorf("%w: InitScript configures the instances itself",
					ErrUnsupported)
			}

			members, err := c.replicaset(replicaset)
			if err != nil {
				return err
			}
			leader, err := c.find(instance)
			if err != nil {
				return err
			}
			if !slices.Contains(members, leader) {
				return fmt.Errorf("instance %s is not in replicaset %s", instance, replicaset)
			}
			if !leader.isServing() {
				return fmt.Errorf("instance %s can't become the leader: it is not running",
					instance)
			}

			for idx := range s.replicasets {
				if s.replicasets[idx].Name == replicaset {
					s.replicasets[idx].Leader = instance
				}
			}
			return nil
		},
	}
}

// SetConfig merges options over the current configuration in the same way and
// with the same limitations as Spec.Config. It works only with BackendConfig.
//
// An option that Tarantool is not able to change on the fly takes effect after
// Instance.Restart, the log has a warning about it.
func SetConfig(options map[string]any) Mutation {
	return Mutation{
		// The values may be secrets.
		text: fmt.Sprintf("SetConfig(%s)", strings.Join(optionPaths(options, ""), ", ")),
		apply: func(c *Cluster, s *settings) error {
			if c.backend != BackendConfig {
				return fmt.Errorf("%w: SetConfig needs BackendConfig, the cluster uses %s",
					ErrUnsupported, c.backend)
			}

			normalized, err := normalize(options)
			if err != nil {
				return err
			}
			topology.Merge(s.config, normalized)
			return nil
		},
	}
}

// optionPaths returns the sorted names of the options.
func optionPaths(options map[string]any, prefix string) []string {
	var res []string
	for _, key := range slices.Sorted(maps.Keys(options)) {
		if section, ok := options[key].(map[string]any); ok && len(section) > 0 {
			res = append(res, optionPaths(section, prefix+key+".")...)
			continue
		}
		res = append(res, prefix+key)
	}

	return res
}

// Update changes the configuration of a running cluster and waits until it is
// applied and the instances are ready, as in Start. The time is limited by
// Spec.StartTimeout, and a restoration of the previous configuration, see
// below, may take the same time again. The mutations are applied at once, in one
// reload. Parallel calls are executed one by one.
//
// If a leader is changed, the instances that must be read-only are updated
// first. The new leader is updated after it has got all their changes, so
// there are never two leaders among the updated instances. Tarantool 2.11 and
// early versions of 3.x make a snapshot on the former leader for that.
//
// Stopped instances get the new configuration when they are restarted. Paused
// ones are skipped too, so a former leader is still writable after
// Instance.Resume: call Update without mutations to apply the current
// configuration to all the running instances.
//
// If Tarantool refuses the new configuration, the previous one is restored. If
// Update fails for another reason, for example because of ctx, the new one
// stays.
func (c *Cluster) Update(ctx context.Context, mutations ...Mutation) error {
	if !c.running.Load() || c.closed.Load() {
		return errors.New("failed to update: the cluster is not running")
	}

	select {
	case c.updating <- struct{}{}:
		defer func() { <-c.updating }()
	case <-ctx.Done():
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("failed to update: %w", err)
	}
	// Close deletes the files after the last update.
	if c.closed.Load() {
		return errors.New("failed to update: the cluster is not running")
	}

	names := make([]string, 0, len(mutations))
	for _, m := range mutations {
		names = append(names, m.text)
	}
	c.journal.add(event{Event: "update", Details: names})

	if err := c.update(ctx, mutations); err != nil {
		err = fmt.Errorf("failed to update: %w", err)
		c.fail("update_failed", err)
		return c.withLogs(err)
	}

	c.journal.add(event{Event: "updated"})

	return nil
}

func (c *Cluster) update(ctx context.Context, mutations []Mutation) error {
	old := c.currentSettings()

	next, err := old.clone()
	if err != nil {
		return err
	}

	for idx, m := range mutations {
		if m.apply == nil {
			return &permanentError{fmt.Errorf("mutation %d is empty", idx)}
		}
		if err := m.apply(c, &next); err != nil {
			return &permanentError{err}
		}
	}

	if c.initScript {
		return &permanentError{fmt.Errorf("%w: InitScript configures the instances itself",
			ErrUnsupported)}
	}

	files, err := c.build(next, c.initPath)
	if err != nil {
		return &permanentError{err}
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	if err := c.writeFiles(files); err != nil {
		return err
	}
	c.setSettings(next)

	err = c.apply(ctx, next, files)
	if refused := (*refusedError)(nil); !errors.As(err, &refused) {
		return err
	}

	// The instances that have already accepted the new configuration must not
	// differ from the others.
	return errors.Join(err, c.rollback(old))
}

// rollback restores the previous configuration.
func (c *Cluster) rollback(old settings) error {
	// The context of Update may be about to expire.
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()

	files, err := c.build(old, c.initPath)
	if err == nil {
		err = c.writeFiles(files)
	}
	if err == nil {
		c.setSettings(old)
		err = c.apply(ctx, old, files)
	}
	if err != nil {
		return fmt.Errorf("failed to restore the previous configuration: %w", err)
	}

	return nil
}

// apply makes the running instances use the files of the configuration.
//
// Instances may be stopped, paused, resumed and restarted in the meantime, so
// each check starts from the current set of the running ones and continues with
// those that have not been updated yet.
func (c *Cluster) apply(ctx context.Context, s settings, files map[string][]byte) error {
	// chosen are the leaders by the names of replicasets.
	chosen := map[string]string{}
	for _, rs := range s.replicasets {
		leader, err := c.leaderOf(rs, files)
		if err != nil {
			return err
		}
		chosen[rs.Name] = leader
	}

	// updated are the runs of the instances that use the new files.
	updated := map[*Instance]int{}

	return c.wait(ctx, c.instances, func(ctx context.Context, _ *Cluster) error {
		var leaders, others []*Instance
		for _, i := range c.instances {
			switch {
			case !i.isServing():
				// A paused instance has to be updated after that again.
				delete(updated, i)
			case chosen[i.replicaset] == i.name:
				leaders = append(leaders, i)
			default:
				others = append(others, i)
			}
		}
		if len(leaders)+len(others) == 0 {
			return nil // They read the files at the next start.
		}

		if err := c.reload(ctx, others, true, updated); err != nil {
			return err
		}
		if err := forEach(leaders, func(_ int, leader *Instance) error {
			return leader.caughtUp(ctx, slices.DeleteFunc(slices.Clone(others),
				func(i *Instance) bool { return i.replicaset != leader.replicaset }))
		}); err != nil {
			return err
		}
		if err := c.reload(ctx, leaders, false, updated); err != nil {
			return err
		}

		if err := healthy(ctx, c); err != nil {
			return err
		}
		for _, leader := range leaders {
			if err := LeaderIs(leader.replicaset, leader.name)(ctx, c); err != nil {
				return err
			}
		}
		return nil
	})
}

// refusedError is an error of Tarantool about a new configuration.
type refusedError struct {
	err error
}

func (e *refusedError) Error() string {
	return "Tarantool has refused the configuration: " + e.err.Error()
}

func (e *refusedError) Unwrap() error {
	return e.err
}

// reloadCode applies the configuration. The first argument is true for
// BackendConfig, the second one tells that the instance must be read-only. It
// returns true if the instance is busy and has to be asked again, and an error
// if the configuration is refused.
//
// A transaction that is being written to the WAL is committed after the switch
// to read-only and is not in the vclock yet. The barrier waits for it, otherwise
// the new leader would not know about it. The global variable is for a repeated
// request after an interrupted one.
const reloadCode = `
local is_config, read_only = ...

if is_config then
    if require('config'):info().status:find('in_progress') ~= nil then
        return true, nil
    end
elseif rawget(_G, '` + bootscript.ReadyGlobal + `') ~= true then
    return true, nil
end

if not box.info.ro then
    rawset(_G, '__testcluster_barrier', true)
end

local ok, err
if is_config then
    local config = require('config')
    ok, err = pcall(config.reload, config)
else
    ok, err = pcall(box.cfg, {read_only = read_only})
end
if not ok and is_config and tostring(err):find('in progress') ~= nil then
    return true, nil -- An interrupted request is still being executed.
end
if not ok then
    return false, tostring(err)
end

if read_only and rawget(_G, '__testcluster_barrier') then
    if not pcall(box.ctl.wal_sync or box.snapshot) then
        return true, nil -- For example, another snapshot is in progress.
    end
    rawset(_G, '__testcluster_barrier', nil)
end

if not read_only and box.info.ro_reason == 'synchro' then
    return false, 'the queue of synchronous transactions belongs to another instance, ' ..
        'call box.ctl.demote() there first'
end

return false, nil
`

// reload applies the files to running instances that are not in updated, and
// adds them there. An instance may be in the middle of a restart, then an error
// asks to repeat.
func (c *Cluster) reload(ctx context.Context, instances []*Instance, readOnly bool,
	updated map[*Instance]int) error {
	// Elections manage the state on their own.
	if c.backend == BackendScript && c.hasElections() {
		return nil
	}

	runs := make([]int, len(instances))
	err := forEach(instances, func(idx int, i *Instance) error {
		run := i.currentRun()
		if updated[i] == run {
			runs[idx] = run
			return nil
		}

		var answer struct {
			_msgpack struct{} `msgpack:",asArray"`

			Busy  bool
			Error *string
		}
		if err := i.ask(ctx, &answer, reloadCode,
			c.backend == BackendConfig, readOnly); err != nil {
			return err
		}

		switch {
		case answer.Busy:
			return fmt.Errorf("instance %s is starting or is being reconfigured", i.name)
		case answer.Error != nil:
			return &permanentError{&refusedError{
				fmt.Errorf("instance %s: %s", i.name, *answer.Error)}}
		}
		runs[idx] = run
		return nil
	})

	for idx, i := range instances {
		if runs[idx] != 0 {
			updated[i] = runs[idx]
		}
	}

	return err
}

// caughtUp checks that a future leader has all the changes of the others, which
// are read-only already. A leader that is writable may be ahead of them or not
// follow them at all.
func (i *Instance) caughtUp(ctx context.Context, others []*Instance) error {
	positions := make([]position, len(others))
	err := forEach(others, func(idx int, other *Instance) error {
		return other.ask(ctx, &positions[idx], positionCode)
	})
	if err != nil {
		return err
	}

	var pos position
	if err := i.ask(ctx, &pos, positionCode); err != nil {
		return err
	}
	if !pos.ReadOnly {
		return nil
	}
	if err := pos.reached(mergeVclocks(positions)); err != nil {
		return fmt.Errorf("the new leader has not got all the changes: instance %s: %w",
			i.name, err)
	}

	return nil
}

func (c *Cluster) setSettings(s settings) {
	c.settingsMu.Lock()
	defer c.settingsMu.Unlock()

	c.settings = s
}

// currentRun returns the number of starts.
func (i *Instance) currentRun() int {
	i.mu.Lock()
	defer i.mu.Unlock()

	return i.runs
}

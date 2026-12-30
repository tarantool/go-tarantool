// Package topology builds a declarative Tarantool 3.x configuration of a
// test cluster.
package topology

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
)

const (
	// groupName is the name of the only group of a cluster.
	groupName = "default"
	// instanceVar is a variable that Tarantool replaces with the name of
	// a starting instance.
	instanceVar = "{{ instance_name }}"

	failoverOff    = "off"
	failoverManual = "manual"
)

var (
	// nameRe matches the names Tarantool accepts for instances and
	// replicasets. Such names are also safe as path components.
	nameRe = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)
	// socketDirRe matches the paths that Tarantool can parse as a part of
	// a URI. For example, a space and a question mark are not allowed there.
	socketDirRe = regexp.MustCompile(`^[a-zA-Z0-9/._~#,%@:&;'()+=$-]*$`)
)

// Replicaset is a named set of instances.
type Replicaset struct {
	Name      string
	Instances []string
	// Leader is an instance name. If empty, the first instance is the leader.
	// It is used only with the "manual" failover, the default one.
	Leader string
}

// Params are the parameters of a configuration.
type Params struct {
	Replicasets []Replicaset
	// Overrides are merged over the generated global options. Maps are merged
	// recursively, other values replace the generated ones. A nil value resets
	// an option to the default of Tarantool.
	//
	// Options of one replicaset or instance are set by their full path:
	// groups.default.replicasets.<replicaset>.instances.<instance>. New groups,
	// replicasets and instances cannot be added this way.
	//
	// The options the test cluster itself depends on cannot be overridden in
	// any scope, Build returns an error for them: iproto.listen,
	// iproto.advertise.peer, the service user in credentials.users, log.to,
	// process.work_dir, process.pid_file, process.background, snapshot.dir,
	// wal.dir, vinyl.dir, database.instance_uuid, database.replicaset_uuid and
	// leader of a replicaset.
	Overrides map[string]any
	// Dir is the cluster directory: every instance works in Dir/<instance>.
	// The path must be absolute.
	Dir string
	// SocketDir is a directory with a short path for unix sockets. The path
	// must be absolute.
	SocketDir string
	// User and Password are the credentials of a service user with the role
	// super. The user is also used for replication.
	User, Password string
}

// Paths are the locations of the files of an instance.
type Paths struct {
	Dir, Log, Snap, WAL, Vinyl, Socket string
}

// InstancePaths returns the locations the configuration sets for an instance.
// Log is the exception: the configuration directs the log to stderr, and the
// one who starts the process redirects it to the file.
func InstancePaths(p Params, instance string) Paths {
	dir := filepath.Join(p.Dir, instance)

	return Paths{
		Dir:    dir,
		Log:    filepath.Join(dir, "tarantool.log"),
		Snap:   filepath.Join(dir, "snap"),
		WAL:    filepath.Join(dir, "wal"),
		Vinyl:  filepath.Join(dir, "vinyl"),
		Socket: filepath.Join(p.SocketDir, instance+".sock"),
	}
}

// Build validates the parameters and returns the configuration as JSON, which
// is a subset of YAML. It never modifies Overrides. The returned error lists
// all the problems found.
//
// The failover is "manual" unless Overrides change replication.failover, for
// the whole cluster or for a replicaset. With another failover the leader is
// not set, and an explicit Leader is an error. With the "off" failover
// Tarantool makes all instances of a replicaset read-only if there are several
// of them, so the replicaset is not able to start. That is why the first
// instance gets database.mode "rw", unless Overrides set database.mode in any
// scope of this replicaset.
//
// The "conditional" section of Overrides is not evaluated: a failover set
// there is not taken into account.
func Build(p Params) ([]byte, error) {
	overrides, err := normalize(p.Overrides)
	if err != nil {
		return nil, errors.Join(append(validate(p), err)...)
	}

	conf := generate(p)
	Merge(conf, overrides)

	errs := validate(p)
	errs = append(errs, checkOverrides(p, overrides)...)
	errs = append(errs, checkFailover(p, conf)...)
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	for _, rs := range p.Replicasets {
		setWritable(conf, rs)
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(conf); err != nil {
		return nil, fmt.Errorf("encode the configuration: %w", err)
	}

	return buf.Bytes(), nil
}

// generate returns the configuration without the options that depend on
// the failover.
func generate(p Params) map[string]any {
	replicasets := map[string]any{}
	for _, rs := range p.Replicasets {
		instances := map[string]any{}
		for _, name := range rs.Instances {
			// With a random UUID, a leader that has lost its data would be
			// a new instance, and nobody is writable to register it.
			instances[name] = map[string]any{
				"database": map[string]any{"instance_uuid": InstanceUUID(name)},
			}
		}
		replicasets[rs.Name] = map[string]any{
			"database":  map[string]any{"replicaset_uuid": ReplicasetUUID(rs.Name)},
			"instances": instances,
		}
	}

	paths := InstancePaths(p, instanceVar)

	return map[string]any{
		"credentials": map[string]any{
			"users": map[string]any{
				p.User: map[string]any{
					"password": p.Password,
					"roles":    []any{"super"},
				},
			},
		},
		"iproto": map[string]any{
			"listen": []any{map[string]any{"uri": "unix/:" + paths.Socket}},
			"advertise": map[string]any{
				"peer": map[string]any{"login": p.User},
			},
		},
		"console": map[string]any{"enabled": false},
		"log":     map[string]any{"to": "stderr"},
		"process": map[string]any{
			"work_dir": paths.Dir,
			"pid_file": filepath.Join(paths.Dir, "tarantool.pid"),
		},
		"snapshot":    map[string]any{"dir": paths.Snap},
		"wal":         map[string]any{"dir": paths.WAL},
		"vinyl":       map[string]any{"dir": paths.Vinyl},
		"replication": map[string]any{"failover": failoverManual},
		"groups": map[string]any{
			groupName: map[string]any{"replicasets": replicasets},
		},
	}
}

// protected returns a tree of the options that cannot be overridden in any
// scope. A nil value denotes an option, other nodes are sections.
func protected(p Params) map[string]any {
	return map[string]any{
		"credentials": map[string]any{
			"users": map[string]any{p.User: nil},
		},
		"iproto": map[string]any{
			"listen":    nil,
			"advertise": map[string]any{"peer": nil},
		},
		"log": map[string]any{"to": nil},
		"process": map[string]any{
			"work_dir":   nil,
			"pid_file":   nil,
			"background": nil,
		},
		"snapshot": map[string]any{"dir": nil},
		"wal":      map[string]any{"dir": nil},
		"vinyl":    map[string]any{"dir": nil},
		"database": map[string]any{
			"instance_uuid":   nil,
			"replicaset_uuid": nil,
		},
	}
}

// normalize returns a deep copy that consists only of the types used by
// encoding/json, so typed maps are merged in the same way as map[string]any.
func normalize(overrides map[string]any) (map[string]any, error) {
	data, err := json.Marshal(overrides)
	if err != nil {
		return nil, fmt.Errorf("overrides: %w", err)
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()

	var res map[string]any
	if err := dec.Decode(&res); err != nil {
		return nil, fmt.Errorf("overrides: %w", err)
	}

	return res, nil
}

// Merge merges src into dst. Maps are merged recursively, other values are
// replaced. The nested maps of src may become a part of dst.
func Merge(dst, src map[string]any) {
	for key, value := range src {
		srcMap, srcOk := value.(map[string]any)
		dstMap, dstOk := dst[key].(map[string]any)
		if srcOk && dstOk {
			Merge(dstMap, srcMap)
		} else {
			dst[key] = value
		}
	}
}

// lookup returns a nested value or nil if there is no such value.
func lookup(conf any, keys ...string) any {
	for _, key := range keys {
		section, ok := conf.(map[string]any)
		if !ok {
			return nil
		}
		conf = section[key]
	}

	return conf
}

// scopes returns the sections with options of a replicaset, from the most
// specific one to the global one.
func scopes(conf map[string]any, replicaset string) []any {
	return []any{
		lookup(conf, "groups", groupName, "replicasets", replicaset),
		lookup(conf, "groups", groupName),
		conf,
	}
}

// failoverOf returns the effective failover of a replicaset.
func failoverOf(conf map[string]any, replicaset string) any {
	for _, scope := range scopes(conf, replicaset) {
		if failover := lookup(scope, "replication", "failover"); failover != nil {
			return failover
		}
	}

	// The default of Tarantool.
	return failoverOff
}

// setWritable makes one instance of a replicaset writable if the failover
// leaves it to the configuration.
func setWritable(conf map[string]any, rs Replicaset) {
	section := lookup(conf, "groups", groupName, "replicasets", rs.Name).(map[string]any)

	switch failoverOf(conf, rs.Name) {
	case failoverManual:
		leader := rs.Leader
		if leader == "" {
			leader = rs.Instances[0]
		}
		section["leader"] = leader
	case failoverOff:
		withMode := scopes(conf, rs.Name)
		for _, name := range rs.Instances {
			withMode = append(withMode, lookup(section, "instances", name))
		}
		for _, scope := range withMode {
			if lookup(scope, "database", "mode") != nil {
				return
			}
		}

		// The section always has the UUID.
		first := lookup(section, "instances", rs.Instances[0], "database").(map[string]any)
		first["mode"] = "rw"
	}
}

// validate checks everything except for the overrides.
func validate(p Params) []error {
	var errs []error

	if p.User == "" {
		errs = append(errs, errors.New("the service user has no name"))
	}
	if p.Password == "" {
		errs = append(errs, errors.New("the service user has no password"))
	}

	errs = append(errs, validateDir("cluster", p.Dir)...)
	errs = append(errs, validateDir("socket", p.SocketDir)...)
	if !socketDirRe.MatchString(p.SocketDir) {
		errs = append(errs, fmt.Errorf(
			"the socket directory %q has characters that are not allowed in a URI",
			p.SocketDir))
	}

	if len(p.Replicasets) == 0 {
		errs = append(errs, errors.New("the cluster has no replicasets"))
	}

	replicasets := map[string]bool{}
	owners := map[string]string{}
	for _, rs := range p.Replicasets {
		if err := validateName(rs.Name); err != nil {
			errs = append(errs, fmt.Errorf("replicaset %q: %w", rs.Name, err))
		}
		if replicasets[rs.Name] {
			errs = append(errs, fmt.Errorf("replicaset %q: the name is not unique", rs.Name))
		}
		replicasets[rs.Name] = true

		if len(rs.Instances) == 0 {
			errs = append(errs, fmt.Errorf("replicaset %q: no instances", rs.Name))
		}
		for _, name := range rs.Instances {
			if err := validateInstance(p, name); err != nil {
				errs = append(errs, fmt.Errorf("replicaset %q: instance %q: %w",
					rs.Name, name, err))
			}
			if owner, ok := owners[name]; ok {
				errs = append(errs, fmt.Errorf(
					"replicaset %q: instance %q: the name is already used in replicaset %q",
					rs.Name, name, owner))
			} else {
				owners[name] = rs.Name
			}
		}

		if rs.Leader != "" && !slices.Contains(rs.Instances, rs.Leader) {
			errs = append(errs, fmt.Errorf(
				"replicaset %q: leader %q is not an instance of the replicaset",
				rs.Name, rs.Leader))
		}
	}

	return errs
}

func validateDir(kind, dir string) []error {
	var errs []error

	// Tarantool resolves relative paths against the working directory of
	// an instance, so they would differ from InstancePaths.
	if !filepath.IsAbs(dir) {
		errs = append(errs, fmt.Errorf("the %s directory %q is not an absolute path", kind, dir))
	}
	if strings.Contains(dir, "{{") {
		errs = append(errs, fmt.Errorf(
			`the %s directory %q contains "{{": Tarantool would treat it as a template`,
			kind, dir))
	}

	return errs
}

func validateName(name string) error {
	if name == "" {
		return errors.New("the name is empty")
	}
	if !nameRe.MatchString(name) {
		return errors.New("the name must start with a lowercase letter, contain only " +
			"lowercase letters, digits, dashes and underscores, and have at most 63 characters")
	}

	return nil
}

func validateInstance(p Params, name string) error {
	if err := validateName(name); err != nil {
		return err
	}

	socket := InstancePaths(p, name).Socket
	if limit := maxSocketPath(); len(socket) > limit {
		return fmt.Errorf("the socket path %q has %d bytes, the limit is %d: "+
			"use a shorter instance name or a shorter temporary directory (TMPDIR)",
			socket, len(socket), limit)
	}

	return nil
}

// maxSocketPath returns the maximum length of a path to a unix socket: the
// size of sun_path without the final NUL.
func maxSocketPath() int {
	switch runtime.GOOS {
	case "darwin", "dragonfly", "freebsd", "netbsd", "openbsd":
		return 104 - 1
	default:
		return 108 - 1
	}
}

// checkFailover checks that a leader is set only when it is applicable.
func checkFailover(p Params, conf map[string]any) []error {
	var errs []error
	for _, rs := range p.Replicasets {
		failover := failoverOf(conf, rs.Name)
		if rs.Leader != "" && failover != failoverManual {
			errs = append(errs, fmt.Errorf(
				"replicaset %q: leader %q cannot be set with replication.failover %q, only with %q",
				rs.Name, rs.Leader, fmt.Sprint(failover), failoverManual))
		}
	}

	return errs
}

// checkOverrides checks that the overrides do not break the test cluster.
func checkOverrides(p Params, overrides map[string]any) []error {
	errs := checkConfig(p, overrides, "")

	conditional, _ := overrides["conditional"].([]any)
	for i, item := range conditional {
		if section, ok := item.(map[string]any); ok {
			errs = append(errs, checkConfig(p, section, fmt.Sprintf("conditional[%d].", i))...)
		}
	}

	return errs
}

// checkConfig checks a cluster configuration: the global options and
// the options of all nested scopes.
func checkConfig(p Params, conf map[string]any, prefix string) []error {
	options := protected(p)
	errs := checkProtected(options, conf, prefix)

	groups, groupErrs := children(conf, "groups", []string{groupName}, prefix)
	errs = append(errs, groupErrs...)
	for _, group := range groups {
		errs = append(errs, checkProtected(options, group.conf, group.prefix)...)

		names := make([]string, 0, len(p.Replicasets))
		instances := map[string][]string{}
		for _, rs := range p.Replicasets {
			names = append(names, rs.Name)
			instances[rs.Name] = rs.Instances
		}

		replicasets, rsErrs := children(group.conf, "replicasets", names, group.prefix)
		errs = append(errs, rsErrs...)
		for _, rs := range replicasets {
			errs = append(errs, checkProtected(options, rs.conf, rs.prefix)...)
			errs = append(errs,
				checkProtected(map[string]any{"leader": nil}, rs.conf, rs.prefix)...)

			nodes, nodeErrs := children(rs.conf, "instances", instances[rs.name], rs.prefix)
			errs = append(errs, nodeErrs...)
			for _, node := range nodes {
				errs = append(errs, checkProtected(options, node.conf, node.prefix)...)
			}
		}
	}

	return errs
}

// scope is a group, a replicaset or an instance in the overrides.
type scope struct {
	name, prefix string
	conf         map[string]any
}

// children returns the scopes nested into conf[key]. Only known names are
// allowed there.
func children(conf map[string]any, key string, known []string, prefix string) ([]scope, []error) {
	value, ok := conf[key]
	if !ok {
		return nil, nil
	}

	section, ok := value.(map[string]any)
	if !ok {
		return nil, []error{notMapError(prefix + key)}
	}

	var (
		res  []scope
		errs []error
	)
	for _, name := range slices.Sorted(maps.Keys(section)) {
		path := prefix + key + "." + name
		if !slices.Contains(known, name) {
			errs = append(errs, fmt.Errorf(
				"overrides: %s is not a part of the cluster, the known names: %q", path, known))
			continue
		}

		child, ok := section[name].(map[string]any)
		if !ok {
			errs = append(errs, notMapError(path))
			continue
		}
		res = append(res, scope{name: name, prefix: path + ".", conf: child})
	}

	return res, errs
}

// checkProtected checks that conf has no options from the tree and does not
// replace the sections with them.
func checkProtected(tree, conf map[string]any, prefix string) []error {
	var errs []error
	for _, key := range slices.Sorted(maps.Keys(tree)) {
		value, ok := conf[key]
		if !ok {
			continue
		}

		subtree, ok := tree[key].(map[string]any)
		if !ok {
			errs = append(errs, fmt.Errorf(
				"overrides: %s is managed by the test cluster and cannot be changed", prefix+key))
			continue
		}

		section, ok := value.(map[string]any)
		if !ok {
			errs = append(errs, notMapError(prefix+key))
			continue
		}
		errs = append(errs, checkProtected(subtree, section, prefix+key+".")...)
	}

	return errs
}

func notMapError(path string) error {
	return fmt.Errorf("overrides: %s must be a map", path)
}

// Package bootscript builds Lua scripts that start instances of a test
// cluster with box.cfg. It is used for Tarantool 2.11, which has no
// declarative configuration, and for clusters of mixed versions.
//
// The caller creates the cluster directory, the directory of sockets and the
// log file. The script creates the directory of the instance and the ones for
// snapshots, xlogs and vinyl files if they do not exist. Tarantool logs to
// stderr, so the caller redirects stderr to the log file.
//
// The current directory of a started instance is its own directory, not the
// one of the init script. The init script can require modules from its
// directory, from .rocks there, and from .rocks in the cluster directory. The
// latter takes precedence.
//
// Limitations that come from Tarantool:
//   - In a replicaset of mixed versions, the leader of the first start must
//     have the oldest version: 2.11 cannot join a replicaset created by 3.x.
//   - A restarted instance waits for the peers that are not running up to
//     replication_connect_timeout, 30 seconds by default, before the init
//     script is run. The timeout can be changed in BoxCfg.
//   - If the first start of a replicaset is interrupted by a kill, before any
//     instance is ready, then 2.11 may be unable to continue from what is left
//     on the disk. The directories are to be removed in this case.
package bootscript

import (
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"sort"
	"strings"

	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
)

// ReadyGlobal is the name of a global variable that the script sets to true
// as its last step, after the init script has finished.
const ReadyGlobal = "__testcluster_ready"

// startedGlobal is the name of a global variable that the script of BuildApp
// sets to true before the init script.
const startedGlobal = "__testcluster_started"

// Values of the election_mode option that the scripts support.
const (
	electionOff       = "off"
	electionManual    = "manual"
	electionCandidate = "candidate"
)

// uriSafe are the characters, besides ASCII letters and digits, that the URI
// parsers of Tarantool 2.11 and 3.x accept in a login and in a password. The
// parsers do not decode percent-encoding there. The comma is left out since
// it separates URIs.
const uriSafe = "-._~!$&'()*+;="

// reservedOptions are the box.cfg options that BoxCfg must not contain, with
// the reasons.
var reservedOptions = map[string]string{
	"listen":           "clients and replicas connect to a generated address",
	"replication":      "it is generated from the topology",
	"replication_anon": "an anonymous replica cannot be a member of a replicaset",
	"read_only":        "it is generated from the leader and election_mode",
	"instance_uuid":    "it is generated from the instance name",
	"replicaset_uuid":  "it is generated from the replicaset name",
	"instance_name":    "it must differ between the instances",
	"replicaset_name":  "it must differ between the replicasets",
	"work_dir":         "it is generated from the cluster directory",
	"memtx_dir":        "it is generated from the cluster directory",
	"wal_dir":          "it is generated from the cluster directory",
	"vinyl_dir":        "it is generated from the cluster directory",
	"log":              "the log is read from stderr",
	"background":       "the process must stay a child of the test",
}

// builtinUsers are the users and the roles that Tarantool creates itself.
var builtinUsers = map[string]bool{
	"admin": true, "guest": true, "public": true, "replication": true, "super": true,
}

// Params are the parameters of the scripts.
type Params struct {
	// Topology describes the instances, the directories and the service user.
	// Its Overrides must be empty: they are options of Tarantool 3.x.
	//
	// The user, the password and the paths of the sockets become a part of
	// a URI, so characters that are special there are refused: Tarantool 2.11
	// has no way to escape them.
	Topology topology.Params
	// BoxCfg are box.cfg options for all the instances. They are merged over
	// the generated ones.
	//
	// A value is nil, a bool, a number, a string, a slice or a map[string]any,
	// nil means the default value of Tarantool. Options that are derived from
	// Topology are refused: listen, replication, replication_anon, read_only,
	// the UUIDs, the names, the directories, and also log and background.
	//
	// If election_mode is "candidate" or "manual", then every instance is
	// started with read_only = false and an explicit Leader is an error: the
	// elections decide which instance is writable. With "manual", nobody is
	// writable after a restart until box.ctl.promote() is called. The "voter"
	// mode is refused, since a leader would never appear.
	BoxCfg map[string]any
	// Init is an absolute path to a Lua file that is run after box.cfg on
	// every instance, or an empty string. It is run after the instance has left
	// the orphan state, or in 10 seconds with a warning in the log. An error in
	// it terminates the process with a non-zero status.
	//
	// BuildCustom requires it and runs it instead of box.cfg.
	Init string
}

// Build validates the parameters and returns a script per instance name. All
// the instances of a replicaset are to be started at the same time.
func Build(p Params) (map[string][]byte, error) {
	if err := validate(p); err != nil {
		return nil, err
	}

	elections, err := electionsEnabled(p.BoxCfg)
	if err != nil {
		return nil, err
	}

	scripts := make(map[string][]byte)

	for _, rs := range p.Topology.Replicasets {
		if elections && rs.Leader != "" {
			return nil, fmt.Errorf("replicaset %q: a leader cannot be set together with elections",
				rs.Name)
		}

		leader := leaderOf(rs)

		for _, name := range rs.Instances {
			paths := topology.InstancePaths(p.Topology, name)
			cfg := map[string]any{
				"listen":            "unix/:" + paths.Socket,
				"replication":       peers(p, rs),
				"read_only":         !elections && name != leader,
				"instance_uuid":     topology.InstanceUUID(name),
				"replicaset_uuid":   topology.ReplicasetUUID(rs.Name),
				"custom_proc_title": name,
				"work_dir":          paths.Dir,
				"memtx_dir":         paths.Snap,
				"wal_dir":           paths.WAL,
				"vinyl_dir":         paths.Vinyl,
			}

			maps.Copy(cfg, p.BoxCfg)

			script, err := render(p, paths, cfg)
			if err != nil {
				return nil, err
			}

			scripts[name] = script
		}
	}

	return scripts, nil
}

// leaderOf returns the name of the instance that is writable.
func leaderOf(rs topology.Replicaset) string {
	if rs.Leader != "" {
		return rs.Leader
	}

	return rs.Instances[0]
}

// peers returns the URIs of all the instances of a replicaset.
func peers(p Params, rs topology.Replicaset) []string {
	res := make([]string, 0, len(rs.Instances))
	for _, name := range rs.Instances {
		socket := topology.InstancePaths(p.Topology, name).Socket
		res = append(res, fmt.Sprintf("%s:%s@unix/:%s",
			p.Topology.User, p.Topology.Password, socket))
	}

	return res
}

// BuildApp returns a script for the app.file option of Tarantool 3.x. It runs
// the init script in the same way as the scripts of Build: after the orphan
// state, with the same search paths of modules and the same report of an
// error. The init script is an absolute path.
//
// Tarantool runs the file again when the configuration is reloaded. The init
// script is run only once, as it is with box.cfg.
func BuildApp(init string) ([]byte, error) {
	if err := validateInit(init); err != nil {
		return nil, err
	}

	var b strings.Builder

	fmt.Fprintf(&b, "if rawget(_G, %[1]s) then\n    return\nend\nrawset(_G, %[1]s, true)\n",
		quote(startedGlobal))
	writeInit(&b, init)

	return []byte(b.String()), nil
}

// validate checks what topology.Build does not: the restrictions of URIs and
// of Lua, and the options of box.cfg.
func validate(p Params) error {
	top := p.Topology

	if len(top.Overrides) != 0 {
		return errors.New("topology overrides are options of Tarantool 3.x, use box.cfg options")
	}

	if _, err := topology.Build(top); err != nil {
		return fmt.Errorf("invalid topology: %w", err)
	}

	if err := validateCredentials(top.User, top.Password); err != nil {
		return err
	}

	if strings.ContainsRune(top.Dir, 0) {
		return fmt.Errorf("cluster directory %q contains a null byte", top.Dir)
	}

	for _, rs := range top.Replicasets {
		for _, name := range rs.Instances {
			socket := topology.InstancePaths(top, name).Socket
			if char, ok := findUnsafe(socket, uriSafe+"/@"); ok {
				return fmt.Errorf("socket path %q contains %q, which is not allowed in a URI",
					socket, char)
			}
		}
	}

	if p.Init != "" {
		if err := validateInit(p.Init); err != nil {
			return err
		}
	}

	for _, option := range sortedKeys(p.BoxCfg) {
		if reason, ok := reservedOptions[option]; ok {
			return fmt.Errorf("box.cfg option %q cannot be set: %s", option, reason)
		}
	}

	return nil
}

func validateInit(init string) error {
	if !filepath.IsAbs(init) {
		return fmt.Errorf("init script %q is not an absolute path", init)
	}

	// The last two are special characters of package.path.
	if i := strings.IndexAny(init, "\x00?;"); i >= 0 {
		return fmt.Errorf("init script %q contains %q", init, init[i])
	}

	return nil
}

func validateCredentials(user, password string) error {
	if builtinUsers[user] {
		return fmt.Errorf("user name %q is reserved by Tarantool", user)
	}

	if char, ok := findUnsafe(user, uriSafe); ok {
		return fmt.Errorf("user name %q contains %q, which is not allowed in a URI", user, char)
	}

	// The password itself is not shown.
	if char, ok := findUnsafe(password, uriSafe); ok {
		return fmt.Errorf("the password contains %q, which is not allowed in a URI", char)
	}

	return nil
}

// findUnsafe returns the first character that is not an ASCII letter, a digit
// or one of the allowed ones.
func findUnsafe(s, allowed string) (rune, bool) {
	for _, char := range s {
		switch {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9':
		case strings.ContainsRune(allowed, char):
		default:
			return char, true
		}
	}

	return 0, false
}

// electionsEnabled tells whether the instances elect a leader themselves.
func electionsEnabled(boxCfg map[string]any) (bool, error) {
	value, ok := boxCfg["election_mode"]
	if !ok || value == nil {
		return false, nil
	}

	switch value {
	case "", electionOff: // Tarantool replaces an empty string with the default.
		return false, nil
	case electionCandidate, electionManual:
		return true, nil
	default:
		return false, fmt.Errorf("box.cfg option \"election_mode\" must be %q, %q or %q, got %#v",
			electionOff, electionManual, electionCandidate, value)
	}
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}

	sort.Strings(keys)

	return keys
}

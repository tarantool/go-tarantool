package testcluster

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"time"

	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
)

// defaultStartTimeout is large, since CI machines are often overloaded. It is
// not reached if an instance dies.
const defaultStartTimeout = time.Minute

// Spec describes a cluster.
type Spec struct {
	// Name is used in the path to the files of the cluster. It is required by
	// New. Run uses the name of the test if it is empty.
	Name string
	// App is the source of Lua code. It may be nil if the options and the
	// modules built into Tarantool are enough.
	App App
	// Modules are Lua modules that depend on the version of Tarantool. For each
	// instance, the entry with the newest Since that is not newer than its
	// Tarantool is used, and it is an error if there is none. So the code of App
	// is common, and a cluster of mixed versions gets several sets of modules:
	//
	//	App:  testcluster.Dir("testdata/app"),
	//	Init: "init.lua",
	//	Modules: []testcluster.Modules{
	//	    {Since: "3.0", From: testcluster.Package("testdata/modules/3")},
	//	    {Since: "2.11", From: testcluster.Dir("testdata/modules/2.11")},
	//	},
	//
	// If the same modules suit all the versions, it is not needed: they may be
	// in .rocks of App. It is an error to have both.
	Modules []Modules
	// Init is a path to a Lua script relative to the directory of App. Every
	// instance runs it after box.cfg. The script can require modules from its
	// directory, from .rocks there, from .rocks of App and from Modules. An
	// error in it terminates the instance, and so fails Start.
	//
	// The script runs on read-only instances too, so changes of the schema are
	// to be made only by the leader:
	//
	//	if not box.info.ro then
	//	    box.schema.space.create('test', {if_not_exists = true})
	//	end
	//
	// On the other instances it may run before these changes arrive.
	//
	// The script runs again after a restart, when the instance has caught up
	// with its peers: before that the leader is read-only too. If it takes more
	// than 10 seconds, the script runs anyway, with a warning in the log.
	Init string
	// InitScript is a path to a Lua script relative to the directory of App
	// that calls box.cfg itself, as vshard.storage.cfg does. It is used instead
	// of Init and works with all the supported versions and only with
	// BackendScript. The options are up to the script, so Config and BoxCfg
	// can't be set.
	//
	// The options that it does not pass to box.cfg have suitable defaults: the
	// directories, the UUIDs and the address to listen on. They must not be
	// changed. The script is told about the cluster by a module:
	//
	//	local cluster = require('testcluster')
	//	-- About this instance:
	//	-- cluster.name, cluster.uuid, cluster.leader (a boolean value),
	//	-- cluster.listen, cluster.socket (a path),
	//	-- cluster.replicaset (a name), cluster.replicaset_uuid.
	//	-- About all the instances:
	//	-- cluster.replicasets[<name>].uuid,
	//	-- cluster.replicasets[<name>].instances[<name>].uuid, and also name,
	//	-- leader, listen and socket.
	//	box.cfg({
	//	    replication = cluster.replication,
	//	    read_only = not cluster.leader,
	//	})
	//
	// The URIs in cluster.replication use the service user, which is created
	// on a writable instance after the script.
	//
	// The cluster does not manage the leaders: Replicaset.Leader is only
	// passed to the script, and Cluster.Update is not supported.
	InitScript string
	// Replicasets are the replicasets of the cluster. At least one is
	// required.
	Replicasets []Replicaset

	// Config are options of the declarative configuration of Tarantool 3.x
	// merged over the generated ones. It is used by BackendConfig.
	//
	// Options of one replicaset or instance are set by the full path:
	// groups.default.replicasets.<replicaset>.instances.<instance>. A nil value
	// resets an option to the default of Tarantool. The options the cluster
	// depends on cannot be changed: the addresses, the directories, the log
	// destination, the leaders and the service user.
	//
	// The failover is "manual" by default. Leader cannot be set with another
	// one.
	Config map[string]any
	// BoxCfg are options of box.cfg merged over the generated ones. It is used
	// by BackendScript. The options the cluster depends on cannot be changed,
	// as in Config. Leader cannot be set with election_mode.
	//
	// Config and BoxCfg are never ignored silently. If only one of them is not
	// nil, it is an error to run the cluster with the backend of the other
	// one. A cluster for both versions sets both, and an empty map says that
	// a backend needs no options. A test that makes sense only with Tarantool
	// 3.x sets Config and requires MinVersion(3, 0): then it is skipped on
	// 2.11.
	BoxCfg map[string]any
	// Backend is the way to configure instances.
	Backend Backend

	// Ready are additional conditions Start waits for. The default ones are
	// described there.
	Ready []Condition
	// Require are the conditions on Tarantool without which the test makes no
	// sense. Tarantool 2.11 is always required.
	Require []Requirement
	// StartTimeout limits the time from the start of the processes to the
	// readiness, both in Start and in Instance.Restart. It is a minute by
	// default. App.Prepare is not limited.
	StartTimeout time.Duration
}

// Replicaset describes a replicaset.
type Replicaset struct {
	// Name is unique in the cluster. Names of replicasets and instances start
	// with a lowercase letter and consist of lowercase letters, digits, dashes
	// and underscores.
	Name string
	// Instances are the instances of the replicaset. At least one is required.
	Instances []InstanceSpec
	// Leader is the name of the writable instance. It is the first one by
	// default. An election or another automatic failover ignores the default,
	// and an explicit Leader is an error with it.
	Leader string
}

// InstanceSpec describes an instance.
type InstanceSpec struct {
	// Name is unique in the whole cluster.
	Name string
	// Binary is a path to Tarantool. The TARANTOOL_BIN environment variable
	// and then "tarantool" from PATH are used if it is empty.
	//
	// If the versions in a replicaset differ, then the leader must have the
	// oldest one, and an election is not supported: an old version cannot join
	// a replicaset created by a newer one.
	Binary string
}

// Backend is a way to configure instances.
type Backend int

const (
	// BackendAuto is BackendConfig if all the instances run Tarantool 3.0 or
	// newer, and BackendScript otherwise.
	BackendAuto Backend = iota
	// BackendConfig generates a config.yaml. It works with Tarantool 3.x.
	BackendConfig
	// BackendScript generates Lua scripts that call box.cfg. It works with all
	// the supported versions.
	BackendScript
)

// String returns the name of the backend.
func (b Backend) String() string {
	switch b {
	case BackendAuto:
		return "auto"
	case BackendConfig:
		return "config"
	case BackendScript:
		return "script"
	default:
		return fmt.Sprintf("Backend(%d)", int(b))
	}
}

// validate checks what can be checked without Tarantool. The topology and the
// options are checked later, by a build of the configuration.
func (s Spec) validate() error {
	for _, script := range []struct{ field, path string }{
		{"Init", s.Init},
		{"InitScript", s.InitScript},
	} {
		if script.path == "" {
			continue
		}
		if s.App == nil {
			return fmt.Errorf("%s is relative to the directory of App, but App is not set",
				script.field)
		}
		if !filepath.IsLocal(script.path) {
			return fmt.Errorf("%s %q is not a path inside of the directory of App",
				script.field, script.path)
		}
	}

	if s.InitScript != "" {
		switch {
		case s.Init != "":
			return errors.New("Init and InitScript can't be used together: " +
				"the latter calls box.cfg itself")
		case len(s.Config) != 0 || len(s.BoxCfg) != 0:
			return errors.New("Config and BoxCfg can't be used with InitScript: " +
				"it calls box.cfg itself")
		case s.Backend == BackendConfig:
			return errors.New("InitScript can't be used with BackendConfig: " +
				"it calls box.cfg itself")
		}
	}

	if err := validateModules(s.Modules); err != nil {
		return err
	}

	if s.StartTimeout < 0 {
		return fmt.Errorf("StartTimeout %s is negative", s.StartTimeout)
	}

	for idx, cond := range s.Ready {
		if cond == nil {
			return fmt.Errorf("Ready[%d] is nil", idx)
		}
	}

	return nil
}

// checkOptions checks that no options are ignored silently.
func (s Spec) checkOptions(backend Backend) error {
	switch {
	case s.InitScript != "":
		return nil // They are empty.
	case backend == BackendConfig && s.BoxCfg != nil && s.Config == nil:
		return errors.New("BoxCfg is set, but the instances are configured with config.yaml: " +
			"set Config too, an empty one if no options are needed there, " +
			"or use BackendScript")
	case backend == BackendScript && s.Config != nil && s.BoxCfg == nil:
		return errors.New("Config is set, but the instances are configured with box.cfg, " +
			"the only way for Tarantool 2.11: set BoxCfg too, an empty one if no options " +
			"are needed there, or require MinVersion(3, 0)")
	default:
		return nil
	}
}

// topologyReplicasets converts the replicasets for the internal packages.
func (s Spec) topologyReplicasets() []topology.Replicaset {
	res := make([]topology.Replicaset, 0, len(s.Replicasets))

	for _, rs := range s.Replicasets {
		names := make([]string, 0, len(rs.Instances))
		for _, instance := range rs.Instances {
			names = append(names, instance.Name)
		}

		res = append(res, topology.Replicaset{
			Name:      rs.Name,
			Instances: names,
			Leader:    rs.Leader,
		})
	}

	return res
}

// normalize returns a deep copy that consists only of the types used by
// encoding/json, so a section is always a map[string]any.
func normalize(config map[string]any) (map[string]any, error) {
	if config == nil {
		// It would become null.
		return map[string]any{}, nil
	}

	data, err := json.Marshal(config)
	if err != nil {
		return nil, fmt.Errorf("invalid Config: %w", err)
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()

	var res map[string]any
	if err := dec.Decode(&res); err != nil {
		return nil, fmt.Errorf("invalid Config: %w", err)
	}

	return res, nil
}

// withApp returns a copy of a normalized configuration that runs a script.
func withApp(config map[string]any, script string) (map[string]any, error) {
	app := map[string]any{}

	if value, ok := config["app"]; ok && value != nil {
		section, ok := value.(map[string]any)
		if !ok {
			return nil, errors.New("invalid Config: app must be a map")
		}

		for key, value := range section {
			if key == "file" || key == "module" {
				return nil, fmt.Errorf("Config sets app.%s, but Init is set too", key)
			}
			app[key] = value
		}
	}

	app["file"] = script

	res := maps.Clone(config)
	res["app"] = app

	return res, nil
}

// hasConnectTimeout tells whether a normalized configuration sets
// replication.connect_timeout in any scope.
func hasConnectTimeout(conf any) bool {
	switch conf := conf.(type) {
	case map[string]any:
		if replication, ok := conf["replication"].(map[string]any); ok {
			if _, ok := replication["connect_timeout"]; ok {
				return true
			}
		}
		return slices.ContainsFunc(slices.Collect(maps.Values(conf)), hasConnectTimeout)
	case []any:
		return slices.ContainsFunc(conf, hasConnectTimeout)
	default:
		return false
	}
}

package bootscript

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
)

// luaCustomCheck checks what the cluster relies on. Without that a mistake in
// the script would look like a timeout.
//
//nolint:dupword // Lua blocks end with "end".
const luaCustomCheck = `if type(box.cfg) == 'function' then
    error('testcluster: the script has not called box.cfg', 0)
end
if box.info.uuid ~= cluster.uuid then
    error(("testcluster: the instance has the UUID %s, but it must be %s: " ..
        "use require('testcluster').uuid"):format(box.info.uuid, cluster.uuid), 0)
end
local function contains(value, str)
    if type(value) ~= 'table' then
        return tostring(value):find(str, 1, true) ~= nil
    end
    for _, item in pairs(value) do
        if contains(item, str) then
            return true
        end
    end
    return false
end
if not contains(box.cfg.listen, cluster.socket) then
    error(("testcluster: the instance does not listen on %s: " ..
        "leave out the listen option or use require('testcluster').listen"):format(
        cluster.socket), 0)
end
`

// BuildCustom returns a script per instance that runs the init script instead
// of box.cfg. The init script has to call box.cfg itself.
//
// The module "testcluster" describes the cluster to the init script. CustomEnv
// sets defaults for the options of box.cfg.
func BuildCustom(p Params) (map[string][]byte, error) {
	if p.Init == "" {
		return nil, errors.New("there is no init script")
	}
	if len(p.BoxCfg) != 0 {
		return nil, errors.New("the init script calls box.cfg itself, so it sets the options")
	}
	if err := validate(p); err != nil {
		return nil, err
	}

	replicasets := map[string]any{}
	for _, rs := range p.Topology.Replicasets {
		instances := map[string]any{}
		for _, name := range rs.Instances {
			instances[name] = describe(p, rs, name)
		}
		replicasets[rs.Name] = map[string]any{
			"uuid":      topology.ReplicasetUUID(rs.Name),
			"instances": instances,
		}
	}

	scripts := make(map[string][]byte)

	for _, rs := range p.Topology.Replicasets {
		for _, name := range rs.Instances {
			// The listen option from the environment would be parsed as a map.
			if socket := topology.InstancePaths(p.Topology, name).Socket; strings.Contains(
				socket, "=") {
				return nil, fmt.Errorf("socket path %q contains \"=\": "+
					"use another temporary directory (TMPDIR)", socket)
			}

			module := describe(p, rs, name)
			module["replicaset"] = rs.Name
			module["replicaset_uuid"] = topology.ReplicasetUUID(rs.Name)
			module["replication"] = peers(p, rs)
			module["replicasets"] = replicasets

			script, err := renderCustom(p, name, module)
			if err != nil {
				return nil, err
			}
			scripts[name] = script
		}
	}

	return scripts, nil
}

// describe returns the fields of the module about one instance.
func describe(p Params, rs topology.Replicaset, name string) map[string]any {
	socket := topology.InstancePaths(p.Topology, name).Socket

	return map[string]any{
		"name":   name,
		"uuid":   topology.InstanceUUID(name),
		"leader": name == leaderOf(rs),
		"socket": socket,
		"listen": "unix/:" + socket,
	}
}

func renderCustom(p Params, name string, module map[string]any) ([]byte, error) {
	paths := topology.InstancePaths(p.Topology, name)

	description, err := literal(module, "testcluster", 0)
	if err != nil {
		return nil, err
	}

	var b strings.Builder

	writeDirs(&b, paths)
	// The default directory of data is the current one.
	fmt.Fprintf(&b, "fio.chdir(%s)\n", quote(paths.Dir))
	fmt.Fprintf(&b, "\nlocal cluster = %s\n", description)
	b.WriteString("package.preload['testcluster'] = function() return cluster end\n\n")

	fmt.Fprintf(&b, "local init, app = %s, %s\n", quote(p.Init), quote(filepath.Dir(p.Init)))
	// Scripts look for their modules relative to it.
	b.WriteString("arg[0] = init\n")
	b.WriteString(luaPackagePath)
	b.WriteString(luaInit)

	b.WriteString("\n")
	b.WriteString(luaCustomCheck)
	writeUser(&b, p)

	fmt.Fprintf(&b, "\nrawset(_G, %s, true)\n", quote(ReadyGlobal))

	return []byte(b.String()), nil
}

// CustomEnv returns environment variables for a script of BuildCustom.
//
// Tarantool uses the TT_* variables for the options that are not passed to
// box.cfg. The others are the ones that the test_helpers package sets, so its
// scripts work without changes.
func CustomEnv(p topology.Params, replicaset, name string) []string {
	paths := topology.InstancePaths(p, name)
	listen := "unix/:" + paths.Socket

	return []string{
		"TT_LISTEN=" + listen,
		"TT_INSTANCE_UUID=" + topology.InstanceUUID(name),
		"TT_REPLICASET_UUID=" + topology.ReplicasetUUID(replicaset),
		"TT_CUSTOM_PROC_TITLE=" + name,
		"TT_WORK_DIR=" + paths.Dir,
		"TT_MEMTX_DIR=" + paths.Snap,
		"TT_WAL_DIR=" + paths.WAL,
		"TT_VINYL_DIR=" + paths.Vinyl,
		"TEST_TNT_LISTEN=" + listen,
		"TEST_TNT_WORK_DIR=" + paths.Dir,
	}
}

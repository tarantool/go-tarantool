package bootscript

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
)

// userTimeout limits the wait for the service user, in seconds.
const userTimeout = 30

// orphanTimeout limits the wait for the end of the orphan state, in seconds.
const orphanTimeout = 10

// bootstrapMarker starts the part of the script that follows box.cfg.
const bootstrapMarker = "-- The instance is configured.\n"

// luaDirs creates the directories: box.cfg fails without them.
//
//nolint:dupword // Lua blocks end with "end".
const luaDirs = `local fio = require('fio')
for _, dir in ipairs(dirs) do
    local ok, err = fio.mktree(dir)
    if not ok then
        error(('testcluster: failed to create %s: %s'):format(dir, err), 0)
    end
end
`

// luaUser creates the service user on the instance that is writable.
//
// The other instances cannot join before the user exists, because they
// authenticate as this user. So only the instance that has bootstrapped the
// replicaset can have no user, and the rest get it with the initial snapshot.
// The user and its privileges are created in one transaction: nobody can see
// the user without them, even if the process is killed.
//
// The loop is for that very instance: with elections it may be read-only for
// some time if it was killed before the user was created and then restarted.
//
//nolint:dupword // Lua blocks end with "end".
const luaUser = `local fiber = require('fiber')
local deadline = fiber.clock() + user_timeout
while not box.schema.user.exists(user) do
    if not box.info.ro then
        local ok, err = pcall(function()
            box.begin()
            box.schema.user.create(user, {password = password})
            box.schema.user.grant(user, 'super')
            box.commit()
        end)
        if not ok then
            box.rollback()
            -- The instance could have become read-only in the middle.
            if not box.info.ro then
                error(('testcluster: failed to create the user: %s'):format(err), 0)
            end
        end
    elseif fiber.clock() > deadline then
        error('testcluster: no service user and the instance is read-only', 0)
    else
        fiber.sleep(0.01)
    end
end
`

// luaOrphan waits until the instance has caught up with its peers.
//
// After a restart Tarantool 3.x returns from box.cfg at once and is read-only
// until it has done that, the leader too. The init script would take the
// leader for a replica. Tarantool 2.11 waits inside of box.cfg. Unavailable
// peers are not waited for: the state depends only on the ones that box.cfg has
// connected to.
const luaOrphan = `local orphan_deadline = require('fiber').clock() + orphan_timeout
while box.info.status == 'orphan' do
    if require('fiber').clock() > orphan_deadline then
        require('log').warn('testcluster: the instance is still an orphan after %d seconds, ' ..
            'the init script is run on a read-only instance', orphan_timeout)
        break
    end
    require('fiber').sleep(0.01)
end
`

// luaPackagePath adds the directory of the init script and .rocks there to the
// search paths of modules.
const luaPackagePath = `package.path = table.concat({
    app .. '/?.lua',
    app .. '/?/init.lua',
    app .. '/.rocks/share/tarantool/?.lua',
    app .. '/.rocks/share/tarantool/?/init.lua',
    package.path,
}, ';')
package.cpath = table.concat({
    app .. '/?.so',
    app .. '/?.dylib',
    app .. '/.rocks/lib/tarantool/?.so',
    app .. '/.rocks/lib/tarantool/?.dylib',
    package.cpath,
}, ';')
`

// A missing module can produce more than 16 KiB of search paths. Write
// the message to stderr so Tarantool's log limit cannot cut off the trace.
const luaInit = `local ok, trace = xpcall(dofile, function(err)
    io.stderr:write('testcluster: the init script failed: ', tostring(err), '\n')
    return debug.traceback('', 2)
end, init)
if not ok then
    error(trace, 0)
end
`

// render returns a script of one instance.
func render(p Params, paths topology.Paths, cfg map[string]any) ([]byte, error) {
	var b strings.Builder

	writeDirs(&b, paths)

	b.WriteString("\nbox.cfg({\n")

	for _, option := range sortedKeys(cfg) {
		value, err := literal(cfg[option], option, 0)
		if err != nil {
			return nil, err
		}

		fmt.Fprintf(&b, "    [%s] = %s,\n", quote(option), value)
	}

	b.WriteString("})\n\n")
	b.WriteString(bootstrapMarker)

	writeUser(&b, p)

	if p.Init != "" {
		b.WriteString("\n")
		writeInit(&b, p.Init)
	}

	fmt.Fprintf(&b, "\nrawset(_G, %s, true)\n", quote(ReadyGlobal))

	return []byte(b.String()), nil
}

// writeDirs writes a code that creates the directories of an instance.
func writeDirs(b *strings.Builder, paths topology.Paths) {
	fmt.Fprintf(b, "local dirs = {%s, %s, %s, %s}\n",
		quote(paths.Dir), quote(paths.Snap), quote(paths.WAL), quote(paths.Vinyl))
	b.WriteString(luaDirs)
}

// writeUser writes a code that creates the service user.
func writeUser(b *strings.Builder, p Params) {
	fmt.Fprintf(b, "local user, password = %s, %s\n",
		quote(p.Topology.User), quote(p.Topology.Password))
	fmt.Fprintf(b, "local user_timeout = %d\n", userTimeout)
	b.WriteString(luaUser)
}

// writeInit writes a code that runs the init script when the instance has
// caught up with its peers.
//
// Explicit paths are used, since the current directory, where Tarantool looks
// for modules and for .rocks, is not the one of the init script by that time.
func writeInit(b *strings.Builder, init string) {
	fmt.Fprintf(b, "local orphan_timeout = %d\n", orphanTimeout)
	b.WriteString(luaOrphan)
	fmt.Fprintf(b, "local init, app = %s, %s\n", quote(init), quote(filepath.Dir(init)))
	b.WriteString(luaPackagePath)
	b.WriteString(luaInit)
}

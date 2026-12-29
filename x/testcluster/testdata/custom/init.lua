-- The script calls box.cfg itself, as vshard.storage.cfg does.
local cluster = require('testcluster')

box.cfg({
    replication = cluster.replication,
    read_only = not cluster.leader,
    replication_timeout = 0.25,
})

if not box.info.ro then
    box.schema.space.create('kv', {if_not_exists = true})
    box.space.kv:create_index('primary', {if_not_exists = true})
end

rawset(_G, 'cluster', cluster)

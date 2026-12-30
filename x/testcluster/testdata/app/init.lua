local storage = require('storage')

-- The tests check that the leader is not taken for a replica.
rawset(_G, 'was_read_only', box.info.ro)

if not box.info.ro then
    box.schema.space.create('kv', {if_not_exists = true})
    box.space.kv:create_index('primary', {if_not_exists = true})
end

rawset(_G, 'api', {
    get = storage.get,
    put = storage.put,
})

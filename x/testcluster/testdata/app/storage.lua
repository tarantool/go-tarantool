local storage = {}

function storage.get(key)
    return box.space.kv:get(key)
end

function storage.put(key, value)
    return box.space.kv:replace({key, value})
end

return storage

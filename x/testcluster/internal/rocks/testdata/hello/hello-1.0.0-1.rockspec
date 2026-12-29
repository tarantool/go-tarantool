rockspec_format = "3.0"
package = "hello"
version = "1.0.0-1"
source = {
    -- LuaRocks needs an absolute path, the test puts it here.
    url = "file://@DIR@/hello.lua",
    dir = ".",
}
description = {
    summary = "A rock for the tests of this package",
    license = "BSD",
}
dependencies = {
    "lua >= 5.1",
}
build = {
    type = "builtin",
    modules = {
        hello = "hello.lua",
    },
}

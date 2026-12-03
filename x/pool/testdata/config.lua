-- Do not set listen yet, so the pool cannot use the instance until it is
-- configured.
box.cfg{
    work_dir = os.getenv("TEST_TNT_WORK_DIR"),
}

box.once("init", function()
    box.schema.user.create('test', { password = 'test' })
    box.schema.user.grant('test', 'read,write,execute', 'universe')
end)

box.cfg{
    listen = os.getenv("TEST_TNT_LISTEN"),
}

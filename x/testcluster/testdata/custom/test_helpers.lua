-- The script is written for the test_helpers package and knows nothing about
-- testcluster.
box.cfg({
    work_dir = os.getenv('TEST_TNT_WORK_DIR'),
})

box.once('init', function()
    box.schema.user.create('test', {password = 'test'})
end)

box.cfg({
    listen = os.getenv('TEST_TNT_LISTEN'),
})

require('console').start()

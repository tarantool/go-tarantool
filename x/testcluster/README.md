# testcluster

Package `testcluster` starts a real Tarantool cluster for Go tests: several
replicasets of several instances, with the readiness, the failures of instances
and the files of a failed test taken care of.

**Experimental:** the API may change or be removed in any release without
notice.

```go
func TestClient(t *testing.T) {
	c := testcluster.Run(t, testcluster.Spec{
		App:  testcluster.Dir("testdata/app"),
		Init: "init.lua",
		Replicasets: []testcluster.Replicaset{{
			Name:      "r1",
			Instances: []testcluster.InstanceSpec{{Name: "a"}, {Name: "b"}, {Name: "c"}},
			Leader:    "a",
		}},
		Ready: []testcluster.Condition{testcluster.FuncExists("api.get")},
	})

	client := NewClient(c.Dialers())
	// ...
	err := c.Instance("a").Kill()
	// ...
}
```

The leader and, on Tarantool 3.x, the options can be changed on the fly:

```go
err := c.Update(ctx, testcluster.SetLeader("r1", "b"), testcluster.SetConfig(
	map[string]any{"iproto": map[string]any{"readahead": 32640}}))
```

Use `New`, `Start` and `Close` instead of `Run` to share a cluster between
tests in `TestMain`.

## Versions of Tarantool

Tarantool 2.11 or newer is needed. The path to it is in the `TARANTOOL_BIN`
environment variable, or `tarantool` is taken from `PATH`.

| | `BackendConfig` | `BackendScript` |
| --- | --- | --- |
| Used by default | if all instances are 3.x | if there is a 2.11 instance |
| Works with | 3.x | 2.11, 3.x and a mix of them |
| Instances are configured with | `config.yaml` | `box.cfg` |
| Options | `Spec.Config` | `Spec.BoxCfg` |

`SetLeader` works with both backends, and `SetConfig` only with `BackendConfig`.

`Spec.Init` works in the same way with both of them. If a test needs options
and has to run on both versions, set both `Config` and `BoxCfg`: options that
would be ignored are an error. If it needs Tarantool 3.x, add
`MinVersion(3, 0)` to `Spec.Require`, and it is skipped on 2.11.

A script that calls `box.cfg` itself, as the ones with `vshard.storage.cfg` do, is
set by `Spec.InitScript` instead. It works on both versions. The directories, the
UUIDs and the address have defaults, and `require('testcluster')` returns the
description of the cluster, see the documentation of the field. Scripts written
for `test_helpers` work without changes if they need only one instance.

## Lua modules

| `Spec.App` | `tt` | Modules |
| --- | --- | --- |
| Not set | Not needed | Only the ones built into Tarantool. |
| `Dir(dir)` | Not needed | `.rocks` in the directory, if there is one. |
| `AppFunc(f)` | Not needed | Whatever the function installs. |
| `Package(dir)` | v3, only to build | From `app.manifest.toml` and `app.manifest.lock`. |

If versions of Tarantool need different versions of modules, keep them in separate
directories and leave only the common code in `App`:

```go
App:  testcluster.Dir("testdata/app"),
Init: "init.lua",
Modules: []testcluster.Modules{
	{Since: "3.0", From: testcluster.Package("testdata/modules/3")},
	{Since: "2.11", From: testcluster.Dir("testdata/modules/2.11")},
},
```

Every instance gets the modules with the newest suitable `Since`, in a cluster of
mixed versions too. A missing `.rocks` is an error there. For 2.11, install it before
the tests with pinned versions, for example `tt rocks install crud 1.9.0` with `tt`
v2.

`Package` runs `tt package build --locked` only if something has changed since the
last build. So a CI job may restore `.rocks`, with its hidden files, from a cache
and have no `tt`. The key of the cache is made of the system, the version of
Tarantool and the hashes of the manifest and of the lock file.

`tt` v3 does not support Tarantool 2.11, so `Package` fails there.

For Tarantool 2.11, or without `tt` v3, install the modules in any other way and set
`TNT_TEST_TT=off`: `Package` uses `.rocks` as it is then. Add `.rocks` and `_build`,
which `tt` creates too, to `.gitignore`.

## Files of a failed test

`Run` keeps the files if the test has failed and logs the path to them:

```text
$TNT_TEST_ARTIFACTS/<package>/<test>/
├── summary.md         # The errors, the versions and the ends of the logs.
├── events.jsonl       # Starts, exits, updates and failed waits with the time.
├── config.yaml        # Or <instance>.lua with BackendScript.
├── config.1.yaml      # The previous versions, if Update was called.
└── <instance>/
    ├── tarantool.log  # The output of all the runs.
    ├── state.json     # box.info, config:info() and fiber.info() at the end.
    ├── snap/
    ├── wal/
    └── vinyl/
```

- A directory for temporary files is used if `TNT_TEST_ARTIFACTS` is not set. The
  path must be absolute for `go test ./...`: tests of every package run in the
  directory of the package.
- If the directory of the test already exists, a numeric suffix is added:
  `TestClient-2`. `Run` logs the path at the start too.
- `state.json` is written only for the instances that are able to answer.
- Only the first 20 clusters of a test binary keep `snap`, `wal` and `vinyl`.
- A panic leaves the files, and so does a timeout of `go test`. After a timeout
  the path is in the output only with `-v`, and a directory `tc-*` with unix
  sockets stays among temporary files. It can be deleted.

In GitHub Actions, upload the directory even if the tests have failed:

```yaml
- run: go test ./...
  env:
    TNT_TEST_ARTIFACTS: ${{ runner.temp }}/test-artifacts
- if: always()
  uses: actions/upload-artifact@v7
  with:
    name: test-artifacts
    path: ${{ runner.temp }}/test-artifacts
    if-no-files-found: ignore
```

## Crashes of Tarantool

If an instance exits on its own, `Start`, `Wait` and `Restart` fail at once with
the ends of the logs. If the test has not handled the exit, `Run` fails it at the
end and keeps the files. A test that crashes an instance on purpose handles that
by a call of `Restart`, `Stop` or `Kill` of this instance.

## Speed

An instance tries to connect to its peers once per `replication.timeout`
(`replication_timeout`), one second by default. A lower value, for example 0.25,
makes starts and restarts of a replicaset faster.

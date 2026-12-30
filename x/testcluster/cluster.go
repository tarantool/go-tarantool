package testcluster

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/bootscript"
	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/process"
	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/workdir"
)

const (
	// serviceUser is the name of a user with the role super.
	serviceUser = "testcluster"
	// configFile is the configuration of BackendConfig.
	configFile = "config.yaml"
	// appFile is a script that runs Spec.Init with BackendConfig.
	appFile = "app.lua"
)

// Cluster is a set of Tarantool instances. Its methods are safe for concurrent
// use, except for a call of Close during Start.
type Cluster struct {
	name    string
	backend Backend
	app     App
	modules []Modules
	// init is Spec.Init or, if initScript is true, Spec.InitScript.
	init       string
	initScript bool
	boxCfg     map[string]any

	ready   []Condition
	timeout time.Duration
	// stopTimeout limits a graceful stop, after that an instance is killed.
	stopTimeout time.Duration

	work *workdir.Workdir
	// params are the parameters of the topology. The leaders there are the
	// initial ones.
	params    topology.Params
	env       []string
	instances []*Instance

	settingsMu sync.Mutex
	settings   settings
	// updating is a lock of Update. It protects the files of the configuration
	// after the start.
	updating chan struct{}
	// initPath is an absolute path to init or an empty string. It is set by
	// Start.
	initPath string
	// configs is the number of written versions of configFile.
	configs int

	journal    *journal
	failuresMu sync.Mutex
	// failures are the errors for the summary.
	failures []string
	// outcomesOfStart are the states of the instances after a failed Start.
	outcomesOfStart []string

	// logf writes to the log of the test.
	logf func(format string, args ...any)

	started atomic.Bool
	// running tells that Start has succeeded.
	running atomic.Bool
	// closed forbids to start processes.
	closed atomic.Bool
	// failed tells that Start has failed.
	failed atomic.Bool

	closeOnce sync.Once
	// The fields below are the results of Close. stopErr is about the instances
	// that have exited on their own or have not reacted to SIGTERM. It is
	// a part of closeErr.
	stopErr  error
	closeErr error
	// kept tells that the files are not deleted.
	kept bool
}

// New checks the specification and creates a directory for a cluster. Use it
// where there is no test, for example in TestMain, and Run in other cases.
// Close must be called even if the cluster is never started.
//
// The error matches ErrRequirement if Tarantool is too old for the
// specification.
func New(spec Spec) (*Cluster, error) {
	c, err := newCluster(spec)
	if err != nil {
		return nil, fmt.Errorf("failed to create a cluster: %w", err)
	}

	return c, nil
}

func newCluster(spec Spec) (*Cluster, error) {
	if spec.Name == "" {
		return nil, errors.New("the specification has no Name")
	}

	if err := spec.validate(); err != nil {
		return nil, err
	}

	config, err := normalize(spec.Config)
	if err != nil {
		return nil, err
	}

	c := &Cluster{
		name:       spec.Name,
		app:        spec.App,
		modules:    slices.Clone(spec.Modules),
		init:       cmp.Or(spec.Init, spec.InitScript),
		initScript: spec.InitScript != "",
		boxCfg:     maps.Clone(spec.BoxCfg),
		ready:      slices.Clone(spec.Ready),
		timeout:    spec.StartTimeout,

		stopTimeout: stopTimeout,
		env:         instanceEnv(os.Environ()),
		logf:        func(string, ...any) {},
		updating:    make(chan struct{}, 1),
		settings:    settings{config: config, replicasets: spec.topologyReplicasets()},
	}
	if c.timeout == 0 {
		c.timeout = defaultStartTimeout
	}

	if err := c.addInstances(spec); err != nil {
		return nil, err
	}

	c.work, err = workdir.New(testPackage(), spec.Name)
	if err != nil {
		return nil, fmt.Errorf("failed to create directories: %w", err)
	}

	c.params = topology.Params{
		Replicasets: spec.topologyReplicasets(),
		Dir:         c.work.Path,
		SocketDir:   c.work.Sockets,
		User:        serviceUser,
		Password:    rand.Text(),
	}

	for _, i := range c.instances {
		i.paths = topology.InstancePaths(c.params, i.name)
	}

	// The directory of the application is not known yet, but it does not affect
	// the validity.
	files, err := c.build(c.settings, c.initIn(c.work.Path))
	if err == nil {
		err = c.checkVersions(files)
	}
	if err == nil {
		c.journal, err = openJournal(filepath.Join(c.Dir(), eventsFile))
	}
	if err != nil {
		return nil, errors.Join(err, c.work.Remove(false))
	}

	details := []string{"backend " + c.backend.String()}
	for _, i := range c.instances {
		details = append(details, fmt.Sprintf("%s: %s, %s", i.name, i.version.text, i.binary))
	}
	c.journal.add(event{Event: "create", Details: details})

	return c, nil
}

// initIn returns a path to the init script in the directory of the application
// or an empty string.
func (c *Cluster) initIn(appDir string) string {
	if c.init == "" {
		return ""
	}

	return filepath.Join(appDir, c.init)
}

// connectTimeoutSet tells whether the user has set
// replication_connect_timeout.
func (c *Cluster) connectTimeoutSet() bool {
	if c.backend == BackendConfig {
		return hasConnectTimeout(c.currentSettings().config)
	}
	_, ok := c.boxCfg["replication_connect_timeout"]

	return ok
}

// instanceEnv returns the environment of an instance.
func (c *Cluster) instanceEnv(i *Instance) []string {
	if !c.initScript {
		return c.env
	}

	return append(slices.Clip(c.env), bootscript.CustomEnv(c.params, i.replicaset, i.name)...)
}

// addInstances finds Tarantool for every instance and chooses the backend.
func (c *Cluster) addInstances(spec Spec) error {
	versions := map[string]version{}

	for _, rs := range spec.Replicasets {
		for _, instance := range rs.Instances {
			binary, err := findBinary(instance.Binary)
			if err != nil {
				return err
			}

			v, ok := versions[binary]
			if !ok {
				if v, err = detectVersion(binary, c.env); err != nil {
					return err
				}
				if err := checkRequirements(v, spec.Require); err != nil {
					return err
				}
				versions[binary] = v
			}

			c.instances = append(c.instances, &Instance{
				cluster:    c,
				name:       instance.Name,
				replicaset: rs.Name,
				binary:     binary,
				version:    v,
			})
		}
	}

	if len(c.instances) == 0 {
		return errors.New("the specification has no instances")
	}

	backend := spec.Backend
	if c.initScript {
		backend = BackendScript
	}

	if len(spec.Modules) > 0 {
		for _, v := range versions {
			if _, err := chooseModules(spec.Modules, v); err != nil {
				return err
			}
		}
	}

	var err error
	c.backend, err = chooseBackend(backend, slices.Collect(maps.Values(versions)))
	if err != nil {
		return err
	}

	return spec.checkOptions(c.backend)
}

// build returns the content of the files of the cluster. The keys are names in
// the directory of the cluster, init is a path to the init script.
func (c *Cluster) build(s settings, init string) (map[string][]byte, error) {
	params := c.params
	params.Replicasets = s.replicasets

	if c.backend == BackendScript {
		return c.buildScripts(params, init)
	}

	files := map[string][]byte{}
	params.Overrides = s.config

	if init != "" {
		app, err := bootscript.BuildApp(init)
		if err != nil {
			return nil, err
		}
		files[appFile] = app

		params.Overrides, err = withApp(s.config, filepath.Join(c.Dir(), appFile))
		if err != nil {
			return nil, err
		}
	}

	config, err := topology.Build(params)
	if err != nil {
		return nil, err
	}
	files[configFile] = config

	return files, nil
}

func (c *Cluster) buildScripts(params topology.Params, init string) (map[string][]byte, error) {
	build := bootscript.Build
	if c.initScript {
		build = bootscript.BuildCustom
	}

	scripts, err := build(bootscript.Params{
		Topology: params,
		BoxCfg:   c.boxCfg,
		Init:     init,
	})
	if err != nil {
		return nil, err
	}

	files := make(map[string][]byte, len(scripts))
	for name, script := range scripts {
		files[scriptFile(name)] = script
	}

	return files, nil
}

func scriptFile(instance string) string {
	return instance + ".lua"
}

// instanceArgs returns the arguments of Tarantool.
func (c *Cluster) instanceArgs(instance string) []string {
	if c.backend == BackendScript {
		return []string{filepath.Join(c.Dir(), scriptFile(instance))}
	}

	return []string{"--name", instance, "--config", filepath.Join(c.Dir(), configFile)}
}

// checkVersions checks that the instance that creates a replicaset has the
// oldest version there. An older instance can't join otherwise.
func (c *Cluster) checkVersions(files map[string][]byte) error {
	for _, rs := range c.params.Replicasets {
		oldest, mixed := c.Instance(rs.Instances[0]), false

		for _, name := range rs.Instances {
			i := c.Instance(name)
			if i.version.major != oldest.version.major ||
				i.version.minor != oldest.version.minor {
				mixed = true
			}
			if !i.version.isAtLeast(oldest.version.major, oldest.version.minor) {
				oldest = i
			}
		}

		if !mixed {
			continue
		}

		leader, err := c.leaderOf(rs, files)
		if err != nil {
			return err
		}
		if leader == "" {
			return fmt.Errorf("replicaset %q has different versions of Tarantool, "+
				"so it needs a fixed leader: an election or a failover other than "+
				"\"manual\" is not supported", rs.Name)
		}

		v := c.Instance(leader).version
		if !oldest.version.isAtLeast(v.major, v.minor) {
			return fmt.Errorf("replicaset %q: leader %q runs %q, but instance %q runs %q: "+
				"an older version can't join a replicaset created by a newer one, "+
				"set Leader to an instance with the oldest version",
				rs.Name, leader, v.text, oldest.name, oldest.version.text)
		}
	}

	return nil
}

// hasElections tells whether the instances of BackendScript elect a leader.
func (c *Cluster) hasElections() bool {
	mode, ok := c.boxCfg["election_mode"]

	return ok && mode != nil && mode != "" && mode != "off"
}

// leaderOf returns a leader set by the configuration or an empty string.
func (c *Cluster) leaderOf(rs topology.Replicaset, files map[string][]byte) (string, error) {
	if c.backend == BackendScript {
		if c.hasElections() {
			return "", nil
		}
		if rs.Leader != "" {
			return rs.Leader, nil
		}
		return rs.Instances[0], nil
	}

	var config struct {
		Groups map[string]struct {
			Replicasets map[string]struct {
				Leader string `json:"leader"`
			} `json:"replicasets"`
		} `json:"groups"`
	}
	if err := json.Unmarshal(files[configFile], &config); err != nil {
		return "", fmt.Errorf("failed to parse the configuration: %w", err)
	}

	for _, group := range config.Groups {
		if section, ok := group.Replicasets[rs.Name]; ok {
			return section.Leader, nil
		}
	}

	return "", nil
}

// Start starts all the instances and waits until every one of them is ready:
//
//   - the configuration is applied: config:info() has the status "ready" or
//     "check_warnings". With the latter the instance works, and the warnings
//     are in its log. A usual one is about privileges for a space that does not
//     exist;
//   - the init script has finished;
//   - box.info.status is "running";
//   - it follows all the other instances of its replicaset.
//
// Nobody has to be writable, use LeaderIs if it is needed. After that it waits
// for the conditions of Spec.Ready.
//
// An error has the reason, all the instances that have exited on their own and
// the ends of the logs. A failed Start leaves no processes, and Close keeps the
// files by default. The cluster can't be started again: a replicaset may be
// unable to continue an interrupted first start.
func (c *Cluster) Start(ctx context.Context) error {
	if !c.started.CompareAndSwap(false, true) {
		return errors.New("failed to start the cluster: Start has already been called")
	}

	err := c.start(ctx)
	if err == nil {
		c.running.Store(true)
		c.journal.add(event{Event: "ready"})
		return nil
	}

	c.saveStates()
	c.outcomesOfStart = c.outcomes()
	c.failed.Store(true)
	c.closed.Store(true)

	// The error is built after the stop: the logs are complete, and nobody else
	// can exit on its own.
	crashes := make([]error, len(c.instances))
	stopErr := c.each(func(idx int, i *Instance) error {
		crash, err := i.halt("kill", (*process.Process).Kill)
		if crash != nil {
			crashes[idx] = crash
		}
		return err
	})

	reasons := errors.Join(crashes...)
	// The reason may be only a part of the crashes.
	if crash := (*crashError)(nil); reasons == nil || !errors.As(err, &crash) {
		reasons = errors.Join(err, reasons)
	}
	err = fmt.Errorf("failed to start the cluster in %s: %w", c.Dir(), reasons)
	c.fail("start_failed", err)
	err = c.withLogs(err)

	return errors.Join(err, stopErr, c.work.Remove(true))
}

func (c *Cluster) start(ctx context.Context) error {
	appDir, err := prepareApp(ctx, c.app, c.appEnv(c.instances[0]))
	if err != nil {
		return err
	}

	if appDir != "" {
		if err := linkRocks(appDir, c.Dir()); err != nil {
			return err
		}
	}

	if err := c.linkModules(ctx, appDir); err != nil {
		return err
	}

	c.initPath = c.initIn(appDir)
	if c.initPath != "" {
		if _, err := os.Stat(c.initPath); err != nil {
			return fmt.Errorf("failed to find the init script: %w", err)
		}
	}

	files, err := c.build(c.currentSettings(), c.initPath)
	if err != nil {
		return err
	}
	if err := c.writeFiles(files); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	// An instance waits for its peers, so nothing is awaited in the loop.
	for _, i := range c.instances {
		if err := i.start(); err != nil {
			return err
		}
	}

	return c.wait(ctx, c.instances, append([]Condition{healthy}, c.ready...)...)
}

// CloseOption is an option of Close.
type CloseOption func(*closeOptions)

type closeOptions struct {
	keep bool
	// keepUnclean keeps the files also if the instances have not stopped
	// cleanly.
	keepUnclean bool
}

// KeepIf tells whether to keep the files of the cluster.
func KeepIf(keep bool) CloseOption {
	return func(opts *closeOptions) {
		opts.keep = keep
	}
}

// Close stops all the instances at the same time with SIGTERM and kills the
// ones that are still running after 15 seconds. It deletes the files of the
// cluster, unless Start has failed or KeepIf says otherwise. A call of Wait in
// another goroutine is interrupted.
//
// It returns an error if an instance had to be killed or had exited on its own
// before, but the cluster is closed anyway. An exit is not reported if it was
// handled by Restart, Stop or Kill of that instance. Repeated calls do nothing
// and return the same result.
func (c *Cluster) Close(opts ...CloseOption) error {
	options := closeOptions{keep: c.failed.Load()}
	for _, opt := range opts {
		opt(&options)
	}

	return c.close(options)
}

func (c *Cluster) close(options closeOptions) error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)

		crashed := slices.ContainsFunc(c.instances, func(i *Instance) bool {
			return i.crash() != nil
		})
		if options.keep || options.keepUnclean && crashed {
			c.saveStates()
		}
		outcomes := c.outcomesOfStart
		if outcomes == nil {
			outcomes = c.outcomes()
		}

		c.stopErr = c.each(func(_ int, i *Instance) error {
			crash, err := i.terminate(context.Background())
			switch {
			case err != nil:
				c.fail("stop_failed", err)
			case crash != nil:
				c.fail("crash", crash)
			}
			return i.haltError(crash, err)
		})
		c.kept = options.keep || options.keepUnclean && c.stopErr != nil

		// An update is interrupted by the flag, and the next ones do not start.
		c.updating <- struct{}{}
		defer func() { <-c.updating }()
		c.journal.add(event{Event: "close"})

		err := errors.Join(c.stopErr, c.each(func(_ int, i *Instance) error {
			return i.closeLog()
		}), c.journal.close())
		if c.kept {
			err = errors.Join(err, c.report(outcomes))
		}
		if err := errors.Join(err, c.work.Remove(c.kept)); err != nil {
			c.closeErr = fmt.Errorf("failed to close the cluster cleanly: %w", err)
		}
	})

	return c.closeErr
}

// Dir returns the directory with the files of the cluster.
func (c *Cluster) Dir() string {
	return c.work.Path
}

// Instance returns an instance by the name. It panics if there is no such
// instance.
func (c *Cluster) Instance(name string) *Instance {
	i, err := c.find(name)
	if err != nil {
		panic("testcluster: " + err.Error())
	}

	return i
}

// Instances returns all the instances in the order of Spec.
func (c *Cluster) Instances() []*Instance {
	return slices.Clone(c.instances)
}

// Dialers returns dialers of all the instances by their names, see
// Instance.Dialer.
func (c *Cluster) Dialers() map[string]tarantool.Dialer {
	res := make(map[string]tarantool.Dialer, len(c.instances))
	for _, i := range c.instances {
		res[i.name] = i.Dialer()
	}

	return res
}

const identifyCode = `return box.info.name or '', box.info.uuid`

// Identify returns the name of the instance that has answered. The user of the
// connection must be allowed to run eval.
func (c *Cluster) Identify(ctx context.Context, doer tarantool.Doer) (string, error) {
	var answer struct {
		_msgpack struct{} `msgpack:",asArray"`

		Name, UUID string
	}

	request := tarantool.NewEvalRequest(identifyCode).Args([]any{}).Context(ctx)
	if err := doer.Do(request).GetTyped(&answer); err != nil {
		return "", fmt.Errorf("failed to identify an instance: %w", err)
	}

	for _, i := range c.instances {
		if answer.Name == i.name || answer.UUID == topology.InstanceUUID(i.name) {
			return i.name, nil
		}
	}

	return "", fmt.Errorf("failed to identify an instance: "+
		"the one with the name %q and the UUID %s is not from the cluster",
		answer.Name, answer.UUID)
}

func (c *Cluster) find(name string) (*Instance, error) {
	names := make([]string, 0, len(c.instances))
	for _, i := range c.instances {
		if i.name == name {
			return i, nil
		}
		names = append(names, i.name)
	}

	return nil, fmt.Errorf("unknown instance %q, the known ones: %q", name, names)
}

// replicaset returns the instances of a replicaset.
func (c *Cluster) replicaset(name string) ([]*Instance, error) {
	names := make([]string, 0, len(c.params.Replicasets))
	for _, rs := range c.params.Replicasets {
		if rs.Name == name {
			return c.members(rs), nil
		}
		names = append(names, rs.Name)
	}

	return nil, fmt.Errorf("unknown replicaset %q, the known ones: %q", name, names)
}

func (c *Cluster) members(rs topology.Replicaset) []*Instance {
	res := make([]*Instance, 0, len(rs.Instances))
	for _, name := range rs.Instances {
		res = append(res, c.Instance(name))
	}

	return res
}

// peers returns the other instances of the same replicaset.
func (c *Cluster) peers(i *Instance) []*Instance {
	for _, rs := range c.params.Replicasets {
		if slices.Contains(rs.Instances, i.name) {
			return slices.DeleteFunc(c.members(rs), func(peer *Instance) bool {
				return peer == i
			})
		}
	}

	return nil
}

// each calls f for all the instances of the cluster at the same time.
func (c *Cluster) each(f func(idx int, i *Instance) error) error {
	return forEach(c.instances, f)
}

// forEach calls f for all the instances at the same time.
func forEach(instances []*Instance, f func(idx int, i *Instance) error) error {
	errs := make([]error, len(instances))

	var wg sync.WaitGroup
	for idx, i := range instances {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[idx] = f(idx, i)
		}()
	}
	wg.Wait()

	return errors.Join(errs...)
}

// testPackage returns a path of the tested package relative to the module.
func testPackage() string {
	info, ok := debug.ReadBuildInfo()
	if !ok || info.Path == "" {
		return strings.TrimSuffix(filepath.Base(os.Args[0]), ".test")
	}

	// The path of a test binary is the import path with a suffix.
	pkg := strings.TrimSuffix(info.Path, ".test")
	if rel, ok := strings.CutPrefix(pkg, info.Main.Path+"/"); ok {
		return rel
	}

	return pkg
}

package testcluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
)

const (
	// stateFile is a state of an instance in its directory.
	stateFile = "state.json"
	// summaryFile is a description of a failure for a human.
	summaryFile = "summary.md"
	// stateTimeout limits a request for a state. An instance may hang, it is
	// often the reason of the failure.
	stateTimeout = 2 * time.Second
	// maxKeptData is the number of clusters of one test binary that keep
	// snapshots, xlogs and vinyl files. A broken build fails all the tests, and
	// the same data are not worth the space.
	maxKeptData = 20
)

// keptClusters is the number of the clusters that have kept their files.
var keptClusters atomic.Int64

// stateCode returns JSON with the state of an instance. It is encoded there,
// since box.info has values that MessagePack can't carry.
const stateCode = `
local json = require('json').new()
json.cfg({
    encode_use_tostring = true,
    encode_invalid_numbers = true,
    encode_sparse_convert = true,
    encode_max_depth = 128,
})

local state = {boxInfo = box.info(), fiberInfo = require('fiber').info()}
if ... then
    state.configInfo = require('config'):info()
end
return json.encode(state)
`

// saveStates writes the states of the instances that are able to answer. It is
// called before they are stopped.
func (c *Cluster) saveStates() {
	_ = c.each(func(_ int, i *Instance) error {
		if !i.isServing() {
			return nil
		}

		if err := i.saveState(); err != nil {
			c.journal.add(event{Event: "state_failed", Instance: i.name, Error: err.Error()})
		}
		return nil
	})
}

func (i *Instance) saveState() error {
	ctx, cancel := context.WithTimeout(context.Background(), stateTimeout)
	defer cancel()

	var res []string
	if err := i.evalTyped(ctx, &res, stateCode, i.cluster.backend == BackendConfig); err != nil {
		return err
	}
	if len(res) != 1 {
		return fmt.Errorf("unexpected state: %q", res)
	}

	var data bytes.Buffer
	if err := json.Indent(&data, []byte(res[0]), "", "  "); err != nil {
		return fmt.Errorf("unexpected state: %w", err)
	}
	data.WriteByte('\n')

	return os.WriteFile(filepath.Join(i.paths.Dir, stateFile), data.Bytes(), 0o644)
}

// outcomes returns what the instances are doing. It is called before they are
// stopped too.
func (c *Cluster) outcomes() []string {
	res := make([]string, 0, len(c.instances))
	for _, i := range c.instances {
		outcome := i.currentState().String()
		if !i.hasStarted() {
			outcome = "not started"
		}
		if crash := (*exitError)(nil); errors.As(i.crash(), &crash) {
			outcome = "exited on its own: " + exitStatus(crash.err)
		}
		res = append(res, outcome)
	}

	return res
}

// writeSummary writes summaryFile.
func (c *Cluster) writeSummary(outcomes []string, hasData bool) error {
	var b strings.Builder

	fmt.Fprintf(&b, "# %s\n\n", c.name)
	fmt.Fprintf(&b, "The files are in `%s`, the backend is `%s`.\n", c.Dir(), c.backend)
	if !hasData {
		fmt.Fprintf(&b, "\nSnapshots, xlogs and vinyl files are deleted: "+
			"%d clusters of this package have kept them already.\n", maxKeptData)
	}

	b.WriteString("\n| Instance | Replicaset | Tarantool | State at the end |\n")
	b.WriteString("| --- | --- | --- | --- |\n")
	for idx, i := range c.instances {
		fmt.Fprintf(&b, "| %s | %s | %s | %s |\n",
			i.name, i.replicaset, i.version.text, outcomes[idx])
	}

	c.failuresMu.Lock()
	failures := c.failures
	c.failuresMu.Unlock()

	if len(failures) > 0 {
		b.WriteString("\n## Errors of the cluster\n")
		for _, failure := range failures {
			writeBlock(&b, failure)
		}
	}

	b.WriteString("\n## Logs\n")
	for _, i := range c.instances {
		if tail := i.LogTail(); tail != "" {
			fmt.Fprintf(&b, "\n### %s\n", i.name)
			writeBlock(&b, tail)
		}
	}

	return os.WriteFile(filepath.Join(c.Dir(), summaryFile), []byte(b.String()), 0o644)
}

var fenceRe = regexp.MustCompile("`{3,}")

// writeBlock writes a block of code. Its fence is longer than any one in the
// text.
func writeBlock(b *strings.Builder, text string) {
	fence := "```"
	for _, found := range fenceRe.FindAllString(text, -1) {
		if len(found) >= len(fence) {
			fence = found + "`"
		}
	}

	fmt.Fprintf(b, "\n%stext\n%s\n%s\n", fence, text, fence)
}

// report completes the files that are kept. The outcomes are in the order of
// the instances.
func (c *Cluster) report(outcomes []string) error {
	var err error

	hasData := keptClusters.Add(1) <= maxKeptData
	if !hasData {
		err = c.each(func(_ int, i *Instance) error {
			return i.removeData()
		})
	}

	if err := errors.Join(err, c.writeSummary(outcomes, hasData)); err != nil {
		return fmt.Errorf("failed to describe the failure: %w", err)
	}

	return nil
}

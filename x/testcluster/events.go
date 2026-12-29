package testcluster

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/process"
)

// eventsFile is a history of a cluster in its directory.
const eventsFile = "events.jsonl"

// event is a line of eventsFile. All the fields except for the first two depend
// on the event.
type event struct {
	Time  time.Time `json:"time"`
	Event string    `json:"event"`

	Instance string `json:"instance,omitempty"`
	// Run is the number of the start of the instance, PID is its process.
	Run int `json:"run,omitempty"`
	PID int `json:"pid,omitempty"`
	// Status is how a process has exited.
	Status string `json:"status,omitempty"`
	// Error is a reason of a failure without the logs.
	Error string `json:"error,omitempty"`
	// Details are what has been requested.
	Details []string `json:"details,omitempty"`
}

// journal writes events. It is safe for concurrent use.
type journal struct {
	mu   sync.Mutex
	file *os.File
	// err is the first error, the rest of the events are lost after it.
	err error
}

func openJournal(path string) (*journal, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("failed to open the journal of events: %w", err)
	}

	return &journal{file: file}, nil
}

// add writes an event at once, so it survives a crash of the test. A failure is
// returned by close: it must not affect the test itself.
func (j *journal) add(e event) {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.err != nil || j.file == nil {
		return
	}

	// The time is taken under the lock to keep the order.
	e.Time = time.Now()

	data, err := json.Marshal(e)
	if err == nil {
		_, err = j.file.Write(append(data, '\n'))
	}
	if err != nil {
		j.err = fmt.Errorf("failed to write an event: %w", err)
	}
}

func (j *journal) close() error {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.file == nil {
		return j.err
	}

	err := j.file.Close()
	j.file = nil
	if j.err == nil && err != nil {
		j.err = fmt.Errorf("failed to close the journal of events: %w", err)
	}

	return j.err
}

// fail records an error of a method of the cluster for the journal and for the
// summary.
func (c *Cluster) fail(name string, err error) {
	c.journal.add(event{Event: name, Error: err.Error()})

	c.failuresMu.Lock()
	defer c.failuresMu.Unlock()
	c.failures = append(c.failures, err.Error())
}

// watch records the exit of a process. The returned channel is closed after
// that.
func (c *Cluster) watch(instance string, run int, proc *process.Process) <-chan struct{} {
	recorded := make(chan struct{})

	go func() {
		defer close(recorded)

		<-proc.Done()
		c.journal.add(event{Event: "exit", Instance: instance, Run: run, PID: proc.Pid(),
			Status: exitStatus(proc.Err())})
	}()

	return recorded
}

func exitStatus(err error) string {
	if err == nil {
		return "exit status 0"
	}

	return err.Error()
}

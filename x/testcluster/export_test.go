package testcluster

import (
	"time"
)

// BackendOf returns the backend that is really used.
func BackendOf(c *Cluster) Backend {
	return c.backend
}

// InstanceEnv is instanceEnv.
var InstanceEnv = instanceEnv

// Healthy is healthy, the default readiness of all the running instances.
var Healthy Condition = healthy

// SetStopTimeout changes the time given for a graceful stop.
func SetStopTimeout(c *Cluster, timeout time.Duration) {
	c.stopTimeout = timeout
}

// ExhaustKeptData makes the next clusters delete their data. The returned
// function restores the limit.
func ExhaustKeptData() func() {
	keptClusters.Add(maxKeptData)

	return func() { keptClusters.Add(-maxKeptData) }
}

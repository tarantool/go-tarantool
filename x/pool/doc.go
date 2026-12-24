// Package pool is an experimental connection pool for a set of Tarantool
// instances.
//
// Experimental: the package is a prototype of the connection pool planned
// for go-tarantool v4. Its API may change or be removed in any release
// without notice. Do not use it in production code yet.
//
// Compared with the github.com/tarantool/go-tarantool/v3/pool package, it:
//
//   - keeps typed per-instance metadata (Pool[M]) for balancers and
//     subscribers;
//   - never blocks on the network in the constructor and never performs
//     network calls under pool-wide locks;
//   - publishes an immutable snapshot of the pool state on every change,
//     so request routing takes no locks;
//   - delegates instance selection to a pluggable Balancer that builds a
//     Picker per snapshot and returns an ordered plan of candidates;
//   - reports per-instance state (Instances, Summary) and change events
//     (Subscribe), and allows waiting for arbitrary conditions (WaitFor);
//   - can be parked (Deactivate) and resumed (Activate), and several pools
//     can be switched by a Switch, for example between geo-replicated
//     clusters where only one is active; a GeoPool is such a switch with
//     the request methods of Pool, and the Requester interface covers both;
//   - decides whether requests may go to a connected instance by a pluggable
//     Monitor that reports its role and fences it without a reconnection;
//   - can fence an instance that is connected but rejects requests (Opts.Fence),
//     and a FailoverSource moves a GeoPool away from a cluster whose
//     instances are mostly fenced, while an operator can switch it at any
//     time.
package pool

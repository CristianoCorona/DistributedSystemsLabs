package chord

// This file holds the instrumentation used by the measurement harness
// (cmd/bench) to compare Chord with the Chord + Kademlia clone: a counter of
// outgoing RPCs per method, and an optional artificial delay per RPC. Both
// are process-wide, because Call is the single RPC helper of the program and
// the harness runs many nodes in one process. A normal client never touches
// them: the delay is 0 and the counters cost one atomic add per RPC.

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// SimulatedLatency is slept by Call before every RPC. On localhost an RPC
// takes a fraction of a millisecond, so lookup latency would only measure
// CPU time; with a delay per RPC (e.g. 20 ms, a plausible round trip between
// machines) latency instead reflects the number of sequential round trips,
// which is what the lookup algorithms differ in. Kademlia's parallel queries
// overlap their delays, Chord's sequential hops add them up.
// Stored as nanoseconds in an atomic so the harness can change it while
// nodes are running.
var simulatedLatency atomic.Int64

// SetSimulatedLatency sets the delay added to every RPC (0 disables it).
func SetSimulatedLatency(d time.Duration) { simulatedLatency.Store(int64(d)) }

// rpcCounters maps an RPC method name ("Node.FindSuccessor") to an
// *atomic.Int64 counting the calls made to it, successful or not.
var rpcCounters sync.Map

// countRPC is called by Call for every outgoing RPC.
func countRPC(method string) {
	counter, ok := rpcCounters.Load(method)
	if !ok {
		// LoadOrStore: two goroutines may race to create the counter;
		// both end up with the same one.
		counter, _ = rpcCounters.LoadOrStore(method, new(atomic.Int64))
	}
	counter.(*atomic.Int64).Add(1)
}

// RPCCounts returns a snapshot of the RPC counters, by method.
func RPCCounts() map[string]int64 {
	counts := map[string]int64{}
	rpcCounters.Range(func(method, counter any) bool {
		counts[method.(string)] = counter.(*atomic.Int64).Load()
		return true
	})
	return counts
}

// RPCCountsDiff returns after - before for every method, sorted by name, so
// the harness can count the RPCs made during a measurement window.
func RPCCountsDiff(before, after map[string]int64) (methods []string, diff map[string]int64) {
	diff = map[string]int64{}
	for method, count := range after {
		if d := count - before[method]; d > 0 {
			diff[method] = d
			methods = append(methods, method)
		}
	}
	sort.Strings(methods)
	return methods, diff
}

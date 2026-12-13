package chord

// This file holds the only hook the benchmark (cmd/bench) needs in the chord
// package: an optional artificial delay added to every RPC. It is
// process-wide, because Call is the single RPC helper of the program and the
// benchmark runs many nodes in one process. A normal client never sets it.

import (
	"sync/atomic"
	"time"
)

// simulatedLatency is slept by Call before every RPC. On localhost an RPC
// takes a fraction of a millisecond, so lookup latency would only measure
// CPU time; with a delay per RPC (e.g. 20 ms, a plausible round trip between
// machines) latency instead reflects the number of sequential round trips.
// Kademlia's parallel queries overlap their delays, Chord's sequential hops
// add them up. Stored as nanoseconds in an atomic so the benchmark can change
// it while nodes are running.
var simulatedLatency atomic.Int64

// SetSimulatedLatency sets the delay added to every RPC (0 disables it).
func SetSimulatedLatency(d time.Duration) { simulatedLatency.Store(int64(d)) }

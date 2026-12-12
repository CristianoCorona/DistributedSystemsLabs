package chordkad

// This file is the two-phase lookup of the merged protocol:
//
//  1. Kademlia phase (Kademlia paper §2.3): keep a shortlist of the nodes
//     closest to the key in XOR distance; in each round, query the alpha
//     closest nodes not queried yet, in parallel, with FindClosest, and merge
//     the nodes they return. Stop when the k closest nodes have all answered.
//  2. Linear phase: the XOR-closest node is near the key but is not
//     necessarily its successor on the ring, which is what Chord ownership
//     needs. Walk along the ring (successors or predecessors) until a node
//     whose (predecessor, node] interval contains the key.

import (
	"errors"
	"fmt"
	"log"
	"math/big"
	"sort"

	"github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/chord"
)

// LookupStats describes one lookup, for the client and the harness.
type LookupStats struct {
	Rounds       int  // Kademlia rounds: each is up to alpha RPCs in parallel
	KademliaRPCs int  // FindClosest RPCs sent in the Kademlia phase
	LinearRPCs   int  // GetNeighbors RPCs sent in the linear phase
	EarlyStop    bool // the owner was known before the Kademlia phase converged
	// XORClosest is the node closest to the key in XOR distance found by the
	// Kademlia phase; LinearStart is where the linear phase started (equal
	// to XORClosest unless BestStart is on). Both are zero if the lookup
	// stopped early.
	XORClosest  NodeRef
	LinearStart NodeRef
}

// SequentialSteps is the number of round trips the lookup waited for one
// after the other: the Kademlia rounds (their RPCs overlap) plus the linear
// RPCs. It is the number comparable with Chord's hops.
func (s LookupStats) SequentialSteps() int { return s.Rounds + s.LinearRPCs }

// Lookup returns the node that owns key (its successor on the ring).
func (n *Node) Lookup(key *big.Int) (*NodeRef, LookupStats, error) {
	n.lock.Lock()
	local := n.localReplyLocked(key)
	options := n.options
	n.lock.Unlock()

	result, err := runLookup(n.Self, &local, nil, key, n.k, n.alpha, options, true)
	// Every node that answered is a fresh contact for our buckets; every
	// node that did not is removed from them.
	n.observeAll(result.contacted)
	for _, dead := range result.dead {
		n.forget(dead)
	}
	if err != nil {
		return nil, result.stats, err
	}
	log.Printf("Lookup %s: owner %s, %+v", key.Text(16), result.owner.AddressAndPort, result.stats)
	return result.owner, result.stats, nil
}

// FindSuccessorIterative has the signature of chord's, so that the client
// code stays the same.
func (n *Node) FindSuccessorIterative(id *big.Int) (*NodeRef, error) {
	owner, _, err := n.Lookup(id)
	return owner, err
}

// localReplyLocked is what we would answer to a FindClosest for target: the
// lookup treats us as an already-queried node, exactly as Chord's lookup
// answers its first step locally. The caller must hold the lock.
func (n *Node) localReplyLocked(target *big.Int) FindClosestReply {
	predecessor, successors := n.neighborsLocked()
	return FindClosestReply{
		Self:        n.Self,
		Closest:     n.closestLocked(target, n.k),
		Predecessor: predecessor,
		Successors:  successors,
	}
}

// candidate is an entry of the shortlist.
type candidate struct {
	ref      NodeRef
	distance *big.Int          // XOR distance to the key
	queried  bool              // a FindClosest was sent (or answered locally)
	reply    *FindClosestReply // its answer; nil if not queried or dead
}

// lookupResult is what runLookup returns. contacted and dead are reported
// even when err is not nil, so that the caller can update its buckets.
type lookupResult struct {
	owner     *NodeRef
	stats     LookupStats
	contacted []NodeRef // nodes that answered an RPC
	dead      []NodeRef // nodes that did not
}

// errNoCandidates: every node of the shortlist is dead.
var errNoCandidates = errors.New("no live node to query")

// runLookup runs a lookup for key. It is a plain function, not a method,
// because Join calls it while holding the node's lock.
//
//   - local is our own answer (localReplyLocked), or nil when we are not in
//     the ring yet (Join); initial seeds the shortlist in that case.
//   - findOwner false runs only the Kademlia phase (bucket refresh).
func runLookup(self NodeRef, local *FindClosestReply, initial []NodeRef, key *big.Int, k, alpha int, options LookupOptions, findOwner bool) (lookupResult, error) {
	result := lookupResult{}
	shortlist := map[string]*candidate{}
	dead := map[string]bool{}

	add := func(ref NodeRef) {
		if ref.ID == nil || dead[ref.AddressAndPort] || shortlist[ref.AddressAndPort] != nil {
			return
		}
		if local == nil && ref.AddressAndPort == self.AddressAndPort {
			return // joining: we are not a node of the ring yet
		}
		shortlist[ref.AddressAndPort] = &candidate{ref: ref, distance: xorDistance(ref.ID, key)}
	}
	// sorted returns the live candidates, nearest to the key first.
	sorted := func() []*candidate {
		list := make([]*candidate, 0, len(shortlist))
		for _, c := range shortlist {
			list = append(list, c)
		}
		sort.Slice(list, func(a, b int) bool { return list[a].distance.Cmp(list[b].distance) < 0 })
		return list
	}

	var owner *NodeRef
	// absorb merges an answer into the shortlist and, with Piggyback, checks
	// whether the responder's neighbours tell us the owner.
	absorb := func(reply *FindClosestReply) {
		for _, ref := range reply.Closest {
			add(ref)
		}
		if findOwner && options.Piggyback && owner == nil {
			owner = ownerFromNeighbors(reply.Self, reply.Predecessor, reply.Successors, key, true)
		}
	}

	if local != nil {
		shortlist[self.AddressAndPort] = &candidate{ref: self, distance: xorDistance(self.ID, key), queried: true, reply: local}
		absorb(local)
	}
	for _, ref := range initial {
		add(ref)
	}

	// --- Phase 1: Kademlia ---
	for owner == nil {
		// The alpha closest candidates not queried yet, among the k closest.
		var batch []*candidate
		for i, c := range sorted() {
			if i == k || len(batch) == alpha {
				break
			}
			if !c.queried {
				batch = append(batch, c)
			}
		}
		if len(batch) == 0 {
			break // the k closest have all answered: converged
		}
		result.stats.Rounds++
		result.stats.KademliaRPCs += len(batch)

		// Query the batch in parallel and wait for all answers (a round).
		type answer struct {
			c     *candidate
			reply *FindClosestReply
			err   error
		}
		answers := make(chan answer, len(batch))
		for _, c := range batch {
			c.queried = true
			go func(c *candidate) {
				reply := &FindClosestReply{}
				err := chord.Call(c.ref.AddressAndPort, "Node.FindClosest", &FindClosestArgs{Sender: &self, Target: key}, reply)
				answers <- answer{c, reply, err}
			}(c)
		}
		for range batch {
			a := <-answers
			if a.err != nil {
				// Dead: drop it from the shortlist for good.
				dead[a.c.ref.AddressAndPort] = true
				delete(shortlist, a.c.ref.AddressAndPort)
				result.dead = append(result.dead, a.c.ref)
				continue
			}
			a.c.reply = a.reply
			result.contacted = append(result.contacted, a.c.ref)
			absorb(a.reply)
		}
	}

	if owner != nil {
		result.owner = owner
		result.stats.EarlyStop = true
		return result, nil
	}
	answered := sorted()
	if len(answered) == 0 {
		return result, errNoCandidates
	}
	if !findOwner {
		return result, nil
	}
	result.stats.XORClosest = answered[0].ref

	// --- Phase 2: linear search on the ring ---
	// Candidate starting points, best first: the XOR-closest node, or (with
	// BestStart) the nodes that precede the key most closely on the ring.
	// If a walk meets a dead node, the next starting point is tried.
	starts := answered
	if options.BestStart {
		starts = append([]*candidate(nil), answered...)
		sort.SliceStable(starts, func(a, b int) bool {
			return ringDistance(starts[a].ref.ID, key).Cmp(ringDistance(starts[b].ref.ID, key)) < 0
		})
	}
	var lastErr error
	for attempt := 0; attempt < 3 && attempt < len(starts); attempt++ {
		start := starts[attempt]
		if attempt == 0 {
			result.stats.LinearStart = start.ref
		}
		// The start's neighbours are already known if it is us, or (with
		// Piggyback) if it answered a FindClosest.
		var known *FindClosestReply
		if start.reply != nil && (options.Piggyback || start.ref.AddressAndPort == self.AddressAndPort) {
			known = start.reply
		}
		owner, err := linearSearch(self, start.ref, known, key, options, &result)
		if err == nil {
			result.owner = owner
			return result, nil
		}
		lastErr = err
	}
	return result, fmt.Errorf("linear phase failed: %w", lastErr)
}

// linearSearch walks the ring from start to the owner of key. At each node
// it looks at the node's predecessor and successors (one GetNeighbors RPC,
// unless known is given for the first node): if the key is in
// (predecessor, node] the node owns it; if it is in (node, successor] the
// successor owns it. Otherwise it moves one node in the direction of the key
// (whichever way round the ring is shorter): to the predecessor, or to the
// successor; with SuccessorJumps it checks the whole successor list and jumps
// to its last entry, r nodes at a time.
func linearSearch(self, start NodeRef, known *FindClosestReply, key *big.Int, options LookupOptions, result *lookupResult) (*NodeRef, error) {
	current := start
	for step := 0; step < maxSteps; step++ {
		var predecessor *NodeRef
		var successors []NodeRef
		if known != nil {
			predecessor, successors = known.Predecessor, known.Successors
			known = nil
		} else {
			reply := GetNeighborsReply{}
			result.stats.LinearRPCs++
			if err := chord.Call(current.AddressAndPort, "Node.GetNeighbors", &GetNeighborsArgs{Sender: &self}, &reply); err != nil {
				result.dead = append(result.dead, current)
				return nil, err
			}
			result.contacted = append(result.contacted, current)
			predecessor, successors = reply.Predecessor, reply.Successors
		}
		if len(successors) == 0 {
			return nil, fmt.Errorf("%s has no successor", current.AddressAndPort)
		}
		if owner := ownerFromNeighbors(current, predecessor, successors, key, options.SuccessorJumps); owner != nil {
			return owner, nil
		}
		// Clockwise distance from current to the key, against the distance
		// from the key back to current: go the shorter way.
		forward := ringDistance(current.ID, key).Cmp(ringDistance(key, current.ID)) <= 0
		switch {
		case !forward && predecessor != nil:
			current = *predecessor
		case options.SuccessorJumps:
			current = successors[len(successors)-1]
		default:
			current = successors[0]
		}
	}
	return nil, fmt.Errorf("linear phase did not reach the owner in %d steps", maxSteps)
}

// ownerFromNeighbors returns the owner of key if node's neighbourhood
// decides it, nil otherwise: node itself if key is in (predecessor, node],
// the successor whose interval contains the key if it is further on. With
// wholeList false only the first successor is considered.
func ownerFromNeighbors(node NodeRef, predecessor *NodeRef, successors []NodeRef, key *big.Int, wholeList bool) *NodeRef {
	if predecessor != nil && chord.InInterval(predecessor.ID, node.ID, key, true) {
		owner := node
		return &owner
	}
	previous := node
	for i, successor := range successors {
		if i > 0 && !wholeList {
			break
		}
		if chord.InInterval(previous.ID, successor.ID, key, true) {
			owner := successor
			return &owner
		}
		previous = successor
	}
	return nil
}

// ringSize is 2^160.
var ringSize = new(big.Int).Lsh(big.NewInt(1), keySpaceNrBits)

// ringDistance is the clockwise distance from a to b: (b - a) mod 2^160.
func ringDistance(a, b *big.Int) *big.Int {
	d := new(big.Int).Sub(b, a)
	return d.Mod(d, ringSize)
}

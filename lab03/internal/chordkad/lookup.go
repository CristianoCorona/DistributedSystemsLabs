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

// LookupStats describes one lookup, for the client and the benchmark.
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

	// With Piggyback, every answer also tells us the responder's ring
	// neighbours, so the lookup can stop before the Kademlia phase converges:
	//   - owner: a responder said "the key is in (my predecessor, me]". It
	//     has just answered, so it is alive: this answer is final.
	//   - hint: a responder said "the key belongs to my i-th successor". That
	//     node may have died since, or a node may have joined just before
	//     it, so the hint is only where the linear phase starts: the node
	//     confirms with its own neighbours (one RPC), or is skipped if dead.
	var owner *NodeRef
	var hint *walkStart
	absorb := func(reply *FindClosestReply) {
		for _, ref := range reply.Closest {
			add(ref)
		}
		if !findOwner || !options.Piggyback || owner != nil || hint != nil {
			return
		}
		switch i := ownerIndex(reply.Self, reply.Predecessor, reply.Successors, key, true); {
		case i == ownerIsNode:
			found := reply.Self
			owner = &found
		case i >= 0 && reply.Successors[i].AddressAndPort == reply.Self.AddressAndPort:
			// The responder's successor list still points to itself (see
			// selfSuccessor in linearSearch): it is the owner.
			found := reply.Self
			owner = &found
		case i >= 0:
			hint = walkFromList(reply.Self, reply.Successors, i)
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
	for owner == nil && hint == nil {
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

	if owner != nil || hint != nil {
		result.stats.EarlyStop = true
	}
	if owner != nil {
		result.owner = owner
		return result, nil
	}
	var lastErr error
	if hint != nil {
		result.stats.LinearStart = hint.node
		owner, err := linearSearch(self, *hint, key, options, &result)
		if err == nil {
			result.owner = owner
			return result, nil
		}
		lastErr = err // fall back to the normal linear phase below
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
	// BestStart) the nodes nearest to the key on the ring, on either side.
	// If a walk fails (a dead node it cannot get around), the next starting
	// point is tried.
	starts := answered
	if options.BestStart {
		starts = append([]*candidate(nil), answered...)
		sort.SliceStable(starts, func(a, b int) bool {
			return ringGap(starts[a].ref.ID, key).Cmp(ringGap(starts[b].ref.ID, key)) < 0
		})
	}
	for attempt := 0; attempt < 3 && attempt < len(starts); attempt++ {
		start := walkStart{node: starts[attempt].ref}
		if result.stats.LinearStart.ID == nil {
			result.stats.LinearStart = start.node
		}
		// The start's neighbours are already known if it is us, or (with
		// Piggyback) if it answered a FindClosest.
		if reply := starts[attempt].reply; reply != nil && (options.Piggyback || start.node.AddressAndPort == self.AddressAndPort) {
			start.known = reply
		}
		owner, err := linearSearch(self, start, key, options, &result)
		if err == nil {
			result.owner = owner
			return result, nil
		}
		lastErr = err
	}
	return result, fmt.Errorf("linear phase failed: %w", lastErr)
}

// walkStart is where a linear search starts.
type walkStart struct {
	node  NodeRef
	known *FindClosestReply // node's neighbours if already known (no RPC needed)
	// When node was taken from another node's successor list: below is the
	// node before it in that list, which precedes the key, and pending are
	// the entries after it, tried in order if node turns out to be dead
	// (Chord's rule: dead successors are skipped).
	below   *NodeRef
	pending []NodeRef
}

// walkFromList starts a walk at successors[i] of node, as decided by
// ownerIndex.
func walkFromList(node NodeRef, successors []NodeRef, i int) *walkStart {
	below := node
	if i > 0 {
		below = successors[i-1]
	}
	return &walkStart{node: successors[i], below: &below, pending: append([]NodeRef(nil), successors[i+1:]...)}
}

// linearSearch walks the ring from start to the owner of key. At each node
// it learns the node's predecessor and successors (one GetNeighbors RPC,
// unless they are already known):
//
//   - key in (predecessor, node]: the node owns the key. Only a node that
//     has just answered is ever returned, so the owner is alive and agrees.
//   - key in (node, i-th successor] (only i = 0 without SuccessorJumps): go
//     to that successor, which confirms at the next step.
//   - otherwise move towards the key, whichever way round the ring is
//     shorter: to the predecessor, or to the successor (with SuccessorJumps,
//     to the last entry of the list: r nodes at a time).
//
// Dead nodes: a dead successor is skipped (the next entry of the list is
// tried). A dead predecessor while walking back means that, until the ring
// repairs, nobody live sits between the key and the current node, so the
// current node is the owner (the one it will be after the repair).
func linearSearch(self NodeRef, start walkStart, key *big.Int, options LookupOptions, result *lookupResult) (*NodeRef, error) {
	current, known, below, pending := start.node, start.known, start.below, start.pending
	var ownerIfBackFails *NodeRef // see "dead predecessor" above
	visited := map[string]bool{}  // nodes already passed, to stop a walk that loops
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
				switch {
				case len(pending) > 0: // a dead successor: try the next one
					current, pending = pending[0], pending[1:]
					continue
				case ownerIfBackFails != nil: // a dead predecessor
					return ownerIfBackFails, nil
				}
				return nil, err
			}
			result.contacted = append(result.contacted, current)
			predecessor, successors = reply.Predecessor, reply.Successors
		}
		if len(successors) == 0 {
			return nil, fmt.Errorf("%s has no successor", current.AddressAndPort)
		}
		// We reached current from below the key: if its predecessor is
		// unknown (it just died and was cleared), current owns the key.
		if predecessor == nil && below != nil && chord.InInterval(below.ID, current.ID, key, true) {
			owner := current
			return &owner, nil
		}
		i := ownerIndex(current, predecessor, successors, key, options.SuccessorJumps)
		if i == ownerIsNode {
			owner := current
			return &owner, nil
		}
		ownerIfBackFails = nil
		if i >= 0 && successors[i].AddressAndPort == current.AddressAndPort {
			// selfSuccessor: current's successor list still points to
			// itself, which happens for a moment after a second node joins
			// a ring of one (current has not run stabilize yet). Moving
			// "to the successor" would visit current again forever. As
			// Chord's find_successor would (the key is in (n, successor]
			// with successor = n), current is the owner: stabilize fixes
			// the ring right after, and the key handover moves any file.
			owner := current
			return &owner, nil
		}
		if visited[current.AddressAndPort] {
			// Neighbour pointers that disagree (the ring is still
			// settling) can send the walk back and forth; fail fast and
			// let the caller try another start instead of looping.
			return nil, fmt.Errorf("linear phase came back to %s", current.AddressAndPort)
		}
		visited[current.AddressAndPort] = true
		if i >= 0 {
			next := walkFromList(current, successors, i)
			current, below, pending = next.node, next.below, next.pending
			continue
		}
		// Clockwise distance from current to the key, against the distance
		// from the key back to current: go the shorter way.
		forward := ringDistance(current.ID, key).Cmp(ringDistance(key, current.ID)) <= 0
		switch {
		case !forward && predecessor != nil:
			if below != nil && chord.InInterval(below.ID, current.ID, key, true) {
				owner := current
				ownerIfBackFails = &owner
			}
			current, pending = *predecessor, nil
		case options.SuccessorJumps:
			last := len(successors) - 1
			next := walkFromList(current, successors, last)
			current, below, pending = next.node, next.below, nil
		default:
			next := walkFromList(current, successors, 0)
			current, below, pending = next.node, next.below, nil
		}
	}
	return nil, fmt.Errorf("linear phase did not reach the owner in %d steps", maxSteps)
}

// Results of ownerIndex besides a successor index.
const (
	ownerIsNode  = -1 // key in (predecessor, node]
	ownerUnknown = -2 // the neighbourhood does not contain the key
)

// ownerIndex tells who owns key according to node's neighbourhood: the node
// itself (ownerIsNode) if key is in (predecessor, node], successor i if key
// is in (successor i-1, successor i], or ownerUnknown. With wholeList false
// only the first successor is considered.
func ownerIndex(node NodeRef, predecessor *NodeRef, successors []NodeRef, key *big.Int, wholeList bool) int {
	if predecessor != nil && chord.InInterval(predecessor.ID, node.ID, key, true) {
		return ownerIsNode
	}
	previous := node
	for i, successor := range successors {
		if i > 0 && !wholeList {
			break
		}
		if chord.InInterval(previous.ID, successor.ID, key, true) {
			return i
		}
		previous = successor
	}
	return ownerUnknown
}

// ringGap is the distance between a and b along the ring, the shorter way
// round. BestStart uses it rather than "the closest node before the key":
// the shortlist is made of nodes sharing a long prefix with the key, and
// when the key sits at the start of such a prefix (e.g. 1000...) they can
// all be after it, so the closest node before it can be far away (we
// measured walks of 30 nodes). The nearest node on either side is always
// close, and when it follows the key it is usually the owner itself.
func ringGap(a, b *big.Int) *big.Int {
	forward, backward := ringDistance(a, b), ringDistance(b, a)
	if forward.Cmp(backward) < 0 {
		return forward
	}
	return backward
}

// ringSize is 2^160.
var ringSize = new(big.Int).Lsh(big.NewInt(1), keySpaceNrBits)

// ringDistance is the clockwise distance from a to b: (b - a) mod 2^160.
func ringDistance(a, b *big.Int) *big.Int {
	d := new(big.Int).Sub(b, a)
	return d.Mod(d, ringSize)
}

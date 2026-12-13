// Package chord implements the Chord protocol from "Chord: A Scalable
// Peer-to-peer Lookup Protocol for Internet Applications" (Stoica et al.,
// IEEE/ACM ToN 2003): every node and every key gets an ID on a ring of 2^160
// positions, and a key is owned by its successor, the first node whose ID is
// equal to or follows the key clockwise. This package only answers "which node
// owns this ID?"; storing files on top of it is the filestore package's job.
//
// Concurrency model: every Node has one mutex protecting its routing state
// (successors, predecessor, finger table). RPC handlers and the three periodic
// tasks (stabilize, fix_fingers, check_predecessor) run in their own
// goroutines, so every access takes the lock. The lock is never held across an
// RPC: a remote node may be slow, dead, or calling us back, and holding the
// lock while waiting would block (or deadlock) every other goroutine.
package chord

import (
	"crypto/sha1"
	"errors"
	"fmt"
	"log"
	"math/big"
	"sync"
	"time"
)

// NodeRef is the information needed to identify and contact a Chord node.
// It is passed by value over RPC, so it only holds the address and the ID.
type NodeRef struct {
	// Concatenation of ip and port: "<IP>:<Port>"
	AddressAndPort string
	// Position of the node on the ring, in [0, 2^160). Never modified after
	// creation, so the *big.Int can be shared between copies of a NodeRef.
	ID *big.Int
}

// Node is the state of a Chord node. The exported fields are read by the
// client only through State(), which takes the lock and returns copies.
type Node struct {
	Self NodeRef // this node; fixed at creation
	// Successors is the successor list of §IV.E.3 of the paper: the next
	// nodes clockwise, nearest first. It is never empty (Successors[0] is the
	// successor) and holds at most nrSuccessors entries (-r). It is shorter
	// when the ring has fewer than r other nodes.
	Successors  []NodeRef
	Predecessor *NodeRef  // nil when unknown: at start, or after it died
	FingerTable []NodeRef // 1-indexed like the paper: entry 0 is never used

	Files map[string]string // unused: files live in the filestore package

	nrSuccessors             int // -r: the maximum length of Successors
	currentFingerUpdateIndex int // the finger FixFingers refreshed last (1..160)
	stabilizeInterval        time.Duration
	fixFingerInterval        time.Duration
	checkPredecessorInterval time.Duration

	// OnPredecessorNotify, if set, is called (in a new goroutine, without
	// the lock) every time our predecessor notifies us. The client uses it to
	// hand over the files whose keys now belong to the predecessor. It is a
	// callback so that this package does not depend on the filestore package.
	// Set it before the RPC server starts: it is read under the lock but
	// never written after that.
	OnPredecessorNotify func(predecessor NodeRef)

	lock sync.Mutex // protects every field above that changes after NewNode
}

// keySpaceNrBits is m in the paper: IDs are SHA-1 digests, so 160 bits.
var keySpaceNrBits int = 160

// maxSteps bounds an iterative lookup. With N nodes a lookup takes
// O(log N) hops, so 100 is far more than a working ring ever needs; hitting
// it means the routing state is inconsistent, and we return an error instead
// of looping forever.
var maxSteps int = 100

// NewNode builds a node that is not yet part of any ring: Create or Join must
// be called next. If id is nil (no -i flag) the ID is the SHA-1 of
// "<ip>:<port>", as the assignment asks.
//
// The returned node is LOCKED. The RPC server is started between NewNode and
// Create/Join (other nodes must be able to reach us as soon as we join), and
// every RPC handler takes the lock, so incoming requests simply wait until
// Create or Join has initialised the successor and unlocks.
func NewNode(address, port string, id *big.Int, stabilizeIntervalMs, fixFingerIntervalMs, checkPredecessorIntervalMs, nrSuccessors int) *Node {
	addressAndPort := address + ":" + port
	if id == nil {
		id = Hash(addressAndPort)
	}

	node := &Node{
		Self: NodeRef{
			AddressAndPort: addressAndPort,
			ID:             id,
		},
		// Length 1 (the successor, set by Create/Join), capacity r: Stabilize
		// grows the list up to r entries.
		Successors:               make([]NodeRef, 1, nrSuccessors),
		nrSuccessors:             nrSuccessors,
		Predecessor:              nil,
		FingerTable:              make([]NodeRef, keySpaceNrBits+1), // +1: index 0 unused
		Files:                    make(map[string]string),
		currentFingerUpdateIndex: 0, // the first FixFingers call moves it to 1
		stabilizeInterval:        time.Duration(stabilizeIntervalMs) * time.Millisecond,
		fixFingerInterval:        time.Duration(fixFingerIntervalMs) * time.Millisecond,
		checkPredecessorInterval: time.Duration(checkPredecessorIntervalMs) * time.Millisecond,
		lock:                     sync.Mutex{},
	}

	/*
	 * Lock until released in Create or Join to prevent other nodes
	 * from contacting this node before it is fully initialized
	 */
	node.lock.Lock()

	log.Printf("Node created with ID %s at %s", node.Self.ID.Text(16), node.Self.AddressAndPort)

	return node
}

// Create starts a new ring with this node alone in it (paper, Fig. 6
// "create"). As the assignment asks, the successor list and every finger
// point to the node itself: in a ring of one node, we own every key.
// It releases the lock taken by NewNode and starts the periodic tasks; the
// returned cleanup stops their tickers.
func (n *Node) Create() (cleanup func(), err error) {
	defer n.lock.Unlock()
	log.Printf("Creating new Chord ring with node %s", n.Self.AddressAndPort)
	n.Predecessor = nil
	n.Successors = []NodeRef{n.Self}
	for i := 1; i <= keySpaceNrBits; i++ {
		n.FingerTable[i] = n.Self
	}
	cleanup = startRecurringTasks(n)
	return cleanup, nil
}

// Join enters the ring that existingNode belongs to (paper, Fig. 6 "join",
// §IV.E.1): ask the ring who the successor of our own ID is, and take it as
// our successor. Nothing else is set here: the predecessor stays nil and the
// rest of the successor list and the fingers are filled in by the periodic
// tasks. Our successor learns about us when our first Stabilize notifies it.
//
// The lock taken by NewNode is held during the lookup RPCs. This is the one
// exception to "never hold the lock across an RPC", and it is safe: no other
// node knows about us yet, so nobody can be waiting for our lock except
// requests that should wait anyway.
func (n *Node) Join(existingNode NodeRef) (cleanup func(), err error) {
	defer n.lock.Unlock()
	log.Printf("Joining Chord ring via node %s", existingNode.AddressAndPort)
	n.Predecessor = nil

	// previous and onDead are nil: there is no node to fall back to if
	// existingNode is unreachable, and our finger table is still empty.
	// FindSuccessorIterative cannot be used: it would take the lock we hold.
	successor, _, err := findSuccessorFrom(existingNode, nil, n.Self.ID, nil)
	if err != nil {
		return nil, fmt.Errorf("joining via %s: %w", existingNode.AddressAndPort, err)
	}
	// Two nodes with the same ID would break the ring: both would claim the
	// same keys, and since neither ID lies strictly after the other,
	// Stabilize and Notify cannot order them, so lookups and the key
	// handover would give different answers depending on who is asked. The lookup for our own ID
	// returns the node that owns it, so if that node has exactly our ID, the
	// ID is taken: refuse to join. This happens when the same -i is given
	// twice (a SHA-1 collision of two addresses is not a practical concern).
	// The same address is accepted: it is this very node restarted before
	// the ring noticed it died, and its old entry will be replaced by us.
	//
	// The check is best effort: two nodes joining with the same ID at the
	// same time both see the old owner, not each other, and both get in.
	// Preventing that would need agreement between nodes, which Chord
	// does not provide.
	if successor.ID.Cmp(n.Self.ID) == 0 && successor.AddressAndPort != n.Self.AddressAndPort {
		return nil, fmt.Errorf("%w by %s (ID %s)", ErrIDInUse, successor.AddressAndPort, n.Self.ID.Text(16))
	}
	n.Successors = []NodeRef{*successor}
	cleanup = startRecurringTasks(n)
	return cleanup, nil
}

// ErrIDInUse is wrapped by Join when another node already has our ID.
var ErrIDInUse = errors.New("node ID already in use")

// Stabilize is run every --ts ms (paper, Fig. 6 "stabilize", extended with
// the successor list of §IV.E.3). It does four things:
//
//  1. find the first successor that still answers, skipping dead ones: this
//     is what keeps the ring connected when a node fails;
//  2. ask it for its predecessor x; if x sits between us and our successor,
//     a node has joined there and x becomes our successor;
//  3. rebuild the successor list as [successor] + the successor's own list,
//     cut to r entries;
//  4. notify the successor that we think we are its predecessor.
//
// The lock is only held to copy the list in and to store the new list: all
// RPCs happen without it.
func (n *Node) Stabilize() error {
	n.lock.Lock()
	successors := append([]NodeRef(nil), n.Successors...) // a copy: the RPCs below run without the lock
	n.lock.Unlock()

	// 1. One GetNeighbors RPC both checks that a successor is alive and
	// returns its predecessor and successor list, which steps 2 and 3 need.
	successor, neighbors, found := firstLiveNode(successors)
	if !found {
		// More than r consecutive nodes died at once: the paper's model
		// assumes this does not happen. The best we can do is to fall back
		// to being alone; a later join or notify will reconnect us.
		n.lock.Lock()
		n.Successors = []NodeRef{n.Self}
		n.lock.Unlock()
		return fmt.Errorf("all %d successors are unreachable", len(successors))
	}

	// 2. A node x that joined between us and our successor has made itself
	// our successor's predecessor (by notifying it): adopt x. We fetch x's
	// own neighbours too, because step 3 needs x's successor list. If x does
	// not answer, keep the old successor: x may have died right after joining.
	// Interval (n, successor) is exclusive: x == successor is not a change.
	if x := neighbors.Predecessor; x != nil && InInterval(n.Self.ID, successor.ID, x.ID, false) {
		xNeighbors := GetNeighborsReply{}
		if err := Call(x.AddressAndPort, "Node.GetNeighbors", &GetNeighborsArgs{}, &xNeighbors); err == nil {
			successor, neighbors = *x, xNeighbors
		}
	}

	// 3. Our successor list is our successor followed by its list, minus its
	// last entry (paper §IV.E.3). We also stop when the list wraps around to
	// us: in a ring with fewer than r+1 nodes, the successor's list contains
	// us, and every node after that is already in our list.
	newSuccessors := []NodeRef{successor}
	for _, s := range neighbors.Successors {
		if len(newSuccessors) == n.nrSuccessors || s.ID.Cmp(n.Self.ID) == 0 {
			break
		}
		newSuccessors = append(newSuccessors, s)
	}
	// Only this goroutine (and Create/Join, before it started) writes
	// Successors, so the list cannot have changed while we were in the RPCs.
	n.lock.Lock()
	n.Successors = newSuccessors
	n.lock.Unlock()

	// 4. Tell the successor about us; its Notify decides whether we become
	// its predecessor.
	notifyArgs := NotifyArgs{Node: n.Self}
	notifyReply := NotifyReply{}
	return Call(successor.AddressAndPort, "Node.Notify", &notifyArgs, &notifyReply)
}

// firstLiveNode returns the first candidate that answers a GetNeighbors RPC,
// together with its reply (predecessor and successor list), so that callers
// get the liveness check and the neighbours with a single round trip.
// found is false if none of them answers.
func firstLiveNode(candidates []NodeRef) (NodeRef, GetNeighborsReply, bool) {
	for _, candidate := range candidates {
		reply := GetNeighborsReply{}
		err := Call(candidate.AddressAndPort, "Node.GetNeighbors", &GetNeighborsArgs{}, &reply)
		if err == nil {
			return candidate, reply, true
		}
		// Most likely a crashed node: "connection refused", or the RPC
		// deadline if the machine is unreachable.
		log.Printf("Node %s is unreachable: %v", candidate.AddressAndPort, err)
	}
	return NodeRef{}, GetNeighborsReply{}, false
}

// Notify is called (via RPC) by a node that thinks it might be our
// predecessor (paper, Fig. 6 "notify"). We adopt it if we have no
// predecessor, or if it sits between our current predecessor and us.
//
// If, after that, the caller is our predecessor, the OnPredecessorNotify hook
// runs. This happens on every Notify from the predecessor (every --ts ms),
// not only when it changes: the hook moves the files that the predecessor now
// owns, and running it periodically also catches files that were stored here
// during the short window in which the ring had not caught up with a join yet.
// The hook usually finds nothing to move, which is cheap.
func (n *Node) Notify(node NodeRef) error {
	n.lock.Lock()
	if n.Predecessor == nil || InInterval(n.Predecessor.ID, n.Self.ID, node.ID, false) {
		n.Predecessor = &node // node is our own copy (a parameter), so taking its address is safe
	}
	// In a ring of one node we notify ourselves: there is nothing to hand
	// over to ourselves.
	isPredecessor := n.Predecessor.ID.Cmp(node.ID) == 0 && node.ID.Cmp(n.Self.ID) != 0
	hook := n.OnPredecessorNotify
	n.lock.Unlock()

	// In a goroutine and without the lock: the hook makes RPCs (to the
	// predecessor), and Notify is itself an RPC that the caller is waiting on.
	if isPredecessor && hook != nil {
		go hook(node)
	}
	return nil
}

// two and ringSize (2^160) are used to compute finger starts modulo the ring.
var two = big.NewInt(2)
var ringSize = new(big.Int).Exp(two, big.NewInt(int64(keySpaceNrBits)), nil)

// FixFingers is run every --tff ms (paper, Fig. 6 "fix_fingers"). Each call
// refreshes one finger, cycling through 1..160: finger i is the successor of
// (n + 2^(i-1)) mod 2^160. A full round therefore takes 160 * tff ms. Stale
// fingers in the meantime only cost speed, never correctness: lookups are
// correct as long as successors are, and dead fingers are skipped (see
// findSuccessorFrom).
func (n *Node) FixFingers() error {
	n.lock.Lock()
	n.currentFingerUpdateIndex++
	if n.currentFingerUpdateIndex > keySpaceNrBits {
		n.currentFingerUpdateIndex = 1 // wrap to 1: index 0 is unused
	}
	// Local copy of the index: after the lookup we must write to the finger
	// we looked up, whatever the field says by then.
	index := n.currentFingerUpdateIndex
	fingerOffset := new(big.Int).Exp(two, big.NewInt(int64(index-1)), nil)
	idPlusFingerOffset := new(big.Int).Add(n.Self.ID, fingerOffset)
	fingerID := new(big.Int).Mod(idPlusFingerOffset, ringSize) // wrap around the ring
	n.lock.Unlock()

	// The lookup makes RPCs, so it runs without the lock. We do not use
	// defer for the unlock above: the lock is released in the middle of the
	// function, and a deferred Unlock on an error path would unlock twice,
	// which is a fatal error in Go (this used to crash nodes whenever a
	// finger pointed to a dead node).
	successor, err := n.FindSuccessorIterative(fingerID)
	if err != nil {
		return err // keep the old finger: the next round will try again
	}
	n.lock.Lock()
	n.FingerTable[index] = *successor
	n.lock.Unlock()
	return nil
}

// CheckPredecessor is run every --tcp ms (paper, Fig. 6
// "check_predecessor"): if the predecessor does not answer, forget it, so
// that a live node can take its place through Notify. Any cheap RPC works as
// a ping; GetPredecessor is used and its reply ignored.
func (n *Node) CheckPredecessor() error {
	n.lock.Lock()
	predecessor := n.Predecessor
	n.lock.Unlock()
	if predecessor == nil {
		return nil
	}
	args := GetPredecessorArgs{}
	reply := GetPredecessorReply{}
	err := Call(predecessor.AddressAndPort, "Node.GetPredecessor", &args, &reply)
	if err != nil {
		n.lock.Lock()
		// Pointer comparison on purpose: Notify always stores a new pointer,
		// so if the pointer is unchanged, no new predecessor arrived during
		// the RPC and the dead one can be cleared. Otherwise we would erase a
		// live predecessor that notified us in the meantime.
		if n.Predecessor == predecessor {
			n.Predecessor = nil
		}
		n.lock.Unlock()
	}
	return nil
}

// FindSuccessorIterative returns the node that owns id. It is the iterative
// lookup suggested by the assignment: instead of forwarding the request from
// node to node (recursive lookup), this node asks each hop for the next one
// and contacts it itself, so a dead hop is detected here and can be routed
// around. The first step is answered locally; the rest is findSuccessorFrom.
// It must be called without the lock held.
func (n *Node) FindSuccessorIterative(id *big.Int) (*NodeRef, error) {
	successor, _, err := n.FindSuccessorCounted(id)
	return successor, err
}

// FindSuccessorCounted is FindSuccessorIterative that also returns the number
// of FindSuccessor RPCs the lookup made (the "hops", 0 when we own the answer
// locally). The benchmark (cmd/bench) uses it to compare Chord with the
// Kademlia clone; RPCs made to route around dead nodes are not included.
func (n *Node) FindSuccessorCounted(id *big.Int) (*NodeRef, int, error) {
	log.Printf("FindSuccessorIterative called with ID %s on node %s (%s)", id.Text(16), n.Self.AddressAndPort, n.Self.ID.Text(16))
	successor, closestPrecedingNode, err := n.FindSuccessor(id)
	if err != nil {
		return nil, 0, err
	}
	if successor != nil {
		return successor, 0, nil // id is between us and our successor
	}
	// We are the "previous" node of the first hop, and dead nodes we meet
	// are removed from our own finger table.
	return findSuccessorFrom(*closestPrecedingNode, &n.Self, id, n.forgetNode)
}

// errTooManySteps is wrapped by findSuccessorFrom when maxSteps is reached.
var errTooManySteps = errors.New("lookup did not converge")

// findSuccessorFrom runs the iterative lookup loop starting at node start:
// ask the current hop for the successor of id; it either knows it (id is in
// (hop, hop.successor]) or suggests a closer preceding node to ask next.
//
// Failure handling: if a hop does not answer, it is reported to onDead (if
// not nil) and the lookup continues from the first live successor of the
// previous hop instead. Walking along successors is always correct, only
// slower than following fingers, so a stale finger pointing to a dead node
// (ours or another node's) costs a detour, not a failed lookup. previous is
// nil when there is no hop to fall back to (Join): then the error is returned.
//
// It is a plain function, not a method, because Join calls it while holding
// the node's lock.
func findSuccessorFrom(start NodeRef, previous *NodeRef, id *big.Int, onDead func(NodeRef)) (_ *NodeRef, hops int, _ error) {
	closest := start
	for steps := 0; steps < maxSteps; steps++ {
		hops = steps + 1 // this iteration's FindSuccessor RPC
		args := FindSuccessorArgs{ID: id}
		reply := FindSuccessorReply{}
		if err := Call(closest.AddressAndPort, "Node.FindSuccessor", &args, &reply); err != nil {
			if onDead != nil {
				onDead(closest)
			}
			if previous == nil {
				return nil, hops, err
			}
			// Ask the previous hop for its successor list and continue
			// from the first one that is alive.
			neighbors := GetNeighborsReply{}
			if err := Call(previous.AddressAndPort, "Node.GetNeighbors", &GetNeighborsArgs{}, &neighbors); err != nil {
				return nil, hops, err
			}
			next, _, found := firstLiveNode(neighbors.Successors)
			if !found {
				return nil, hops, fmt.Errorf("no live successor of %s: %w", previous.AddressAndPort, err)
			}
			// If id falls between the previous hop and its first live
			// successor, that successor owns id (the dead nodes in between
			// no longer count).
			if InInterval(previous.ID, next.ID, id, true) {
				return &next, hops, nil
			}
			closest = next
			continue
		}
		if reply.Successor != nil {
			log.Printf("findSuccessorFrom found successor %s (%s) for ID %s", reply.Successor.AddressAndPort, reply.Successor.ID.Text(16), id.Text(16))
			return reply.Successor, hops, nil
		}
		if reply.ClosestPrecedingNode == nil {
			// Never sent by our own FindSuccessor; guards against a
			// malformed reply that would make us dereference nil.
			return nil, hops, fmt.Errorf("%s returned neither a successor nor a next hop", closest.AddressAndPort)
		}
		hop := closest // a copy: previous must not change when closest does
		previous = &hop
		closest = *reply.ClosestPrecedingNode
	}
	// An error, not (nil, nil): callers would otherwise dereference a nil
	// successor (Join used to leave the node without a successor this way).
	return nil, hops, fmt.Errorf("%w after %d steps for ID %s", errTooManySteps, maxSteps, id.Text(16))
}

// forgetNode removes a node that did not answer from the finger table, so
// that our next lookups stop routing through it before FixFingers comes back
// to those fingers. The successor list is left alone: Stabilize already skips
// dead successors and rebuilds the list every --ts ms.
func (n *Node) forgetNode(dead NodeRef) {
	n.lock.Lock()
	defer n.lock.Unlock()
	for i := 1; i <= keySpaceNrBits; i++ {
		if n.FingerTable[i].AddressAndPort == dead.AddressAndPort {
			n.FingerTable[i] = NodeRef{} // the zero NodeRef (ID nil) means "no finger"
		}
	}
}

// FindSuccessor is one step of the lookup, answered from local state only
// (paper, Fig. 5 "find_successor", split as in the assignment's iterative
// version): if id is in (n, successor], the successor owns it; otherwise
// return the closest preceding node we know, for the caller to ask next.
// Exactly one of the two results is non-nil.
//
// The results are copies: returning &n.Successors[0] would hand the caller a
// pointer into our slice, which the caller would then read without the lock.
func (n *Node) FindSuccessor(id *big.Int) (successor *NodeRef, closestPrecedingNode *NodeRef, err error) {
	n.lock.Lock()
	defer n.lock.Unlock()
	// Inclusive end: a key equal to the successor's ID belongs to it.
	if InInterval(n.Self.ID, n.Successors[0].ID, id, true) {
		found := n.Successors[0]
		return &found, nil, nil
	}
	closest := n.closestPrecedingNode(id)
	return nil, &closest, nil
}

// closestPrecedingNode returns the known node that most closely precedes id
// (paper, Fig. 5 "closest_preceding_node"). As §IV.E.3 suggests, the
// successor list is searched as well as the finger table: right after a join
// the fingers are still empty, but the successors already let the lookup
// make progress.
//
// If no known node is in (n, id), it returns our successor, never ourselves:
// a node that answers "ask me" makes the caller ask the same node again and
// again until maxSteps (this used to make joins fail silently). The caller
// must hold the lock.
func (n *Node) closestPrecedingNode(id *big.Int) NodeRef {
	var best *NodeRef
	// consider keeps candidate if it is in (n, id) and closer to id than the
	// best so far, i.e. if it lies in (best, id).
	consider := func(candidate NodeRef) {
		if candidate.ID == nil || !InInterval(n.Self.ID, id, candidate.ID, false) {
			return // empty finger, or not between us and id
		}
		if best == nil || InInterval(best.ID, id, candidate.ID, false) {
			best = &candidate // candidate is this call's own copy
		}
	}
	for i := keySpaceNrBits; i >= 1; i-- {
		consider(n.FingerTable[i])
	}
	for _, successor := range n.Successors {
		consider(successor)
	}
	if best == nil {
		return n.Successors[0]
	}
	return *best
}

// Hash maps a string (an "<ip>:<port>" or a file name) to its ID on the
// ring: the SHA-1 digest read as a 160-bit unsigned integer.
func Hash(addressAndPort string) *big.Int {
	hasher := sha1.New()
	hasher.Write([]byte(addressAndPort)) // a hash.Hash never returns a write error
	return new(big.Int).SetBytes(hasher.Sum(nil))
}

// GetPredecessor returns a copy of the predecessor, or nil if unknown.
func (n *Node) GetPredecessor() *NodeRef {
	n.lock.Lock()
	defer n.lock.Unlock()
	if n.Predecessor == nil {
		return nil
	}
	predecessor := *n.Predecessor
	return &predecessor
}

// State is a consistent snapshot of a node's routing state, for PrintState.
// It holds copies, so the caller can read it without the lock.
type State struct {
	Self        NodeRef
	Successors  []NodeRef
	Predecessor *NodeRef
	FingerTable []NodeRef
}

// Neighbors returns copies of the predecessor (nil if unknown) and of the
// successor list. It backs the GetNeighbors RPC used by Stabilize.
func (n *Node) Neighbors() (*NodeRef, []NodeRef) {
	n.lock.Lock()
	defer n.lock.Unlock()
	var predecessor *NodeRef
	if n.Predecessor != nil {
		p := *n.Predecessor
		predecessor = &p
	}
	// append to a nil slice copies the elements: the caller gets its own
	// backing array, not ours.
	return predecessor, append([]NodeRef(nil), n.Successors...)
}

// State returns a snapshot of the routing state, taken under the lock.
func (n *Node) State() State {
	n.lock.Lock()
	defer n.lock.Unlock()
	state := State{
		Self:        n.Self,
		Successors:  append([]NodeRef(nil), n.Successors...),
		FingerTable: append([]NodeRef(nil), n.FingerTable...),
	}
	if n.Predecessor != nil {
		predecessor := *n.Predecessor
		state.Predecessor = &predecessor
	}
	return state
}

// InInterval reports whether id lies in the ring interval (start, end), or
// (start, end] when inclusiveEnd is true, going clockwise from start.
// Intervals can wrap past 0: (200, 10) contains 250 and 5.
// When start == end the interval is the whole ring except start itself
// (plus start, if inclusiveEnd): this is what a ring of one node needs, where
// our successor is ourselves and we own every key.
// It is exported because the client uses it to decide which files the
// predecessor owns.
func InInterval(start, end, id *big.Int, inclusiveEnd bool) bool {
	if end.Cmp(start) > 0 {
		// No wrap: start < id < end.
		return (start.Cmp(id) < 0 && id.Cmp(end) < 0) || (inclusiveEnd && id.Cmp(end) == 0)
	} else {
		// Wraps past 0 (or start == end): id is after start or before end.
		return start.Cmp(id) < 0 || id.Cmp(end) < 0 || (inclusiveEnd && id.Cmp(end) == 0)
	}
}

// startRecurringTasks starts one goroutine per periodic task, each driven by
// its own time.Ticker, so the three intervals are independent as the
// assignment requires. Errors from the tasks are ignored on purpose: a failed
// round (a dead node, a timeout) is simply retried at the next tick, and the
// tasks log what matters themselves.
//
// The returned cleanup stops the tickers. Ticker.Stop does not close the
// channel, so the goroutines stay blocked rather than exit; this does not
// matter because cleanup only runs when the process is about to exit.
func startRecurringTasks(n *Node) (cleanup func()) {
	log.Printf("Starting recurring tasks for node %s", n.Self.AddressAndPort)
	stabilizationTicker := time.NewTicker(n.stabilizeInterval)
	go func() {
		for range stabilizationTicker.C {
			n.Stabilize()
		}
		log.Printf("Stopped stabilization ticker for node %s", n.Self.AddressAndPort)
	}()

	fixFingerTicker := time.NewTicker(n.fixFingerInterval)
	go func() {
		for range fixFingerTicker.C {
			n.FixFingers()
		}
		log.Printf("Stopped fix finger ticker for node %s", n.Self.AddressAndPort)
	}()

	checkPredecessorTicker := time.NewTicker(n.checkPredecessorInterval)
	go func() {
		for range checkPredecessorTicker.C {
			n.CheckPredecessor()
		}
		log.Printf("Stopped check predecessor ticker for node %s", n.Self.AddressAndPort)
	}()

	return func() {
		stabilizationTicker.Stop()
		fixFingerTicker.Stop()
		checkPredecessorTicker.Stop()
	}
}

// NodeInformation formats a node as "<ip>:<port> (<hex ID>)", the format used
// by PrintState and Lookup.
func (n *NodeRef) NodeInformation() string {
	return n.AddressAndPort + " (" + n.ID.Text(16) + ")"
}

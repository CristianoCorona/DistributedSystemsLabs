package main

import (
	"errors"
	"fmt"
	"math/big"
	"time"
)

// The Chord algorithm itself: lookup (Fig. 5) and stabilization (Fig. 6),
// extended with successor lists and failure handling (Sec. IV.E.3).

// maxSteps bounds an iterative lookup. While the ring is still stabilising,
// a lookup may have to walk successor pointers, so keep this generous.
const maxSteps = m

// ===========================================================================
// Lookup
// ===========================================================================

// closestPrecedingNode searches the local finger table AND successor list for
// the node that most closely precedes id (Fig. 5 + the change in IV.E.3).
// Falls back to our successor (handout version), never to ourselves,
// so an iterative lookup always makes progress.
func (n *Node) closestPrecedingNode(id *big.Int) NodeRef {
	n.mu.Lock()
	defer n.mu.Unlock()

	self := n.SelfRef
	best := n.Successors[0]
	found := false

	// Fingers, from farthest to nearest: the first one in (n, id) is the best finger.
	for i := m; i >= 1; i-- {
		f := n.FingerTable[i]
		if between(f.ID, self.ID, id, false) {
			best, found = f, true
			break
		}
	}

	// A successor-list entry may be even closer to id than that finger.
	for _, s := range n.Successors {
		if !between(s.ID, self.ID, id, false) {
			continue
		}
		if !found || between(s.ID, best.ID, id, false) {
			best, found = s, true
		}
	}
	return best
}

// deadNodeError says which hop of a lookup failed, and who suggested it.
type deadNodeError struct {
	Dead        NodeRef
	SuggestedBy NodeRef // the node whose answer pointed us at Dead
	Err         error
}

func (e *deadNodeError) Error() string {
	return fmt.Sprintf("node %s unreachable: %v", e.Dead.Address, e.Err)
}

// find returns the successor of id, starting the iterative search at `start`
// (handout pseudocode). Every step is an RPC, including a step on ourselves,
// which keeps the logic in one place.
func find(id *big.Int, start NodeRef) (NodeRef, error) {
	next, prev := start, start
	for i := 0; i < maxSteps; i++ {
		var reply FindSuccessorReply
		if err := call(next.Address, "FindSuccessor", &FindSuccessorArgs{ID: id}, &reply); err != nil {
			return NodeRef{}, &deadNodeError{Dead: next, SuggestedBy: prev, Err: err}
		}
		if reply.Found {
			return reply.Node, nil
		}
		prev, next = next, reply.Node
	}
	return NodeRef{}, fmt.Errorf("find %x: no answer after %d steps", id, maxSteps)
}

// lookup is find() started at ourselves, with failure handling: if one of OUR
// fingers/successors pointed at a dead node, forget it and try again.
// (Dead entries in other nodes' tables are cleaned up by those nodes the same way.)
func (n *Node) lookup(id *big.Int) (NodeRef, error) {
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		var owner NodeRef
		owner, err = find(id, n.SelfRef)
		if err == nil {
			return owner, nil
		}
		var dead *deadNodeError
		if errors.As(err, &dead) && dead.SuggestedBy.Equals(n.SelfRef) {
			n.forget(dead.Dead)
		} else {
			time.Sleep(200 * time.Millisecond) // a remote table is stale; give it a moment
		}
	}
	return NodeRef{}, err
}

// forget removes a dead node from our successor list and finger table.
func (n *Node) forget(dead NodeRef) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Successor list: drop it, pad the end by repeating the last entry.
	kept := make([]NodeRef, 0, len(n.Successors))
	for _, s := range n.Successors {
		if !s.Equals(dead) {
			kept = append(kept, s)
		}
	}
	if len(kept) == 0 {
		kept = append(kept, n.SelfRef) // everyone we knew is gone
	}
	for len(kept) < len(n.Successors) {
		kept = append(kept, kept[len(kept)-1])
	}
	copy(n.Successors, kept)

	// Fingers: point at our (live) successor until fixFingers finds better.
	for i := 1; i <= m; i++ {
		if n.FingerTable[i].Equals(dead) {
			n.FingerTable[i] = n.Successors[0]
		}
	}
	if n.Predecessor != nil && n.Predecessor.Equals(dead) {
		n.Predecessor = nil
	}
}

// ===========================================================================
// Stabilization (Fig. 6), run periodically from main.go
// ===========================================================================

// stabilize verifies our successor, adopts a closer one if it appeared,
// rebuilds our successor list from it, and notifies it about us.
func (n *Node) stabilize() {
	self := n.SelfRef

	// 1. Find the first live entry in our successor list, and fetch its list.
	succ, succList, ok := NodeRef{}, []NodeRef(nil), false
	for _, s := range n.successorList() {
		var reply SuccessorListReply
		if err := call(s.Address, "GetSuccessorList", &Empty{}, &reply); err == nil {
			succ, succList, ok = s, reply.Successors, true
			break
		}
		n.forget(s)
	}
	if !ok { // all r successors are dead: we're on our own
		succ, succList = self, nil
	}

	// 2. x = successor.predecessor; if x ∈ (n, successor), x is our new successor.
	var pr PredecessorReply
	if err := call(succ.Address, "GetPredecessor", &Empty{}, &pr); err == nil &&
		pr.Has && between(pr.Node.ID, self.ID, succ.ID, false) {
		var reply SuccessorListReply
		if err := call(pr.Node.Address, "GetSuccessorList", &Empty{}, &reply); err == nil {
			succ, succList = pr.Node, reply.Successors
		}
	}

	// 3. Our list = successor + its list minus the last entry (Sec. IV.E.3).
	n.mu.Lock()
	r := len(n.Successors)
	list := append([]NodeRef{succ}, succList...)
	for len(list) < r {
		list = append(list, list[len(list)-1])
	}
	copy(n.Successors, list[:r])
	n.FingerTable[1] = succ
	n.mu.Unlock()

	// 4. Tell our successor we might be its predecessor.
	call(succ.Address, "Notify", &NotifyArgs{Node: self}, &Empty{})
}

// fixFingers refreshes the next finger. As a speed-up it also fills in the
// following fingers whose start falls before that same node (in a small ring
// most of the 160 fingers point at the same few nodes).
func (n *Node) fixFingers() {
	n.mu.Lock()
	n.next++
	if n.next > m {
		n.next = 1
	}
	i := n.next
	self := n.SelfRef
	n.mu.Unlock()

	owner, err := n.lookup(jump(self.ID, i))
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	n.FingerTable[i] = owner
	for n.next < m && between(jump(self.ID, n.next+1), self.ID, owner.ID, true) {
		n.next++
		n.FingerTable[n.next] = owner
	}
}

// checkPredecessor clears our predecessor if it stopped answering,
// so that notify can accept a new one.
func (n *Node) checkPredecessor() {
	p := n.predecessor()
	if p == nil {
		return
	}
	if err := call(p.Address, "Ping", &Empty{}, &Empty{}); err != nil {
		n.mu.Lock()
		if n.Predecessor != nil && n.Predecessor.Equals(*p) {
			n.Predecessor = nil
		}
		n.mu.Unlock()
	}
}

// every runs f every `interval` forever; start it with `go`.
func every(interval time.Duration, f func()) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for range ticker.C {
		f()
	}
}
// Package chordkad is a clone of the chord package that merges in ideas from
// Kademlia ("Kademlia: A Peer-to-peer Information System Based on the XOR
// Metric", Maymounkov and Mazières, 2002), following the approach suggested
// by the assignment: Chord ownership with Kademlia routing.
//
//   - Ownership is Chord's: a key belongs to its successor on the ring. The
//     ring is maintained exactly as in the chord package (successor list,
//     predecessor, stabilize, notify, check_predecessor), and so is the key
//     handover to a new predecessor.
//   - Routing is Kademlia's: the finger table and fix_fingers are replaced by
//     160 k-buckets, filled with every node we hear from and refreshed
//     periodically, and a lookup first runs Kademlia's alpha-parallel search
//     for the nodes closest to the key in XOR distance (lookup.go).
//   - Because the XOR-closest node is not necessarily the key's successor, the
//     lookup ends with a short linear search along the ring (predecessors or
//     successors) to the actual owner.
//
// The package reuses chord's NodeRef, Hash, InInterval and Call, so the file
// store, the key handover and the RPC instrumentation are shared with the
// original implementation. The concurrency model is chord's: one mutex per
// node, never held across an RPC.
package chordkad

import (
	"fmt"
	"log"
	"math/big"
	"sync"
	"time"

	"github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/chord"
)

// NodeRef is chord's NodeRef (a type alias, not a new type), so that values
// can be passed to the shared code (file store, handover) unchanged.
type NodeRef = chord.NodeRef

// keySpaceNrBits is m: IDs are SHA-1 digests, so there are 160 buckets.
const keySpaceNrBits = 160

// maxSteps bounds the linear phase of a lookup, as it bounds Chord's lookup.
const maxSteps = 100

// LookupOptions switches on the "simple additions" described in KADEMLIA.md.
// With all of them false, the lookup is the plain algorithm described by the
// assignment: a Kademlia lookup to convergence, then a linear search that
// moves one node at a time from the XOR-closest node.
type LookupOptions struct {
	// Piggyback: FindClosest replies carry the responder's predecessor and
	// successor list (they always do; this option decides whether the lookup
	// uses them). The lookup then stops as soon as any responder can tell who
	// owns the key, and the linear phase needs no RPC for its first node.
	Piggyback bool
	// BestStart: start the linear phase from the node nearest to the key on
	// the ring (on either side) among all the nodes the Kademlia phase heard
	// about, instead of from the XOR-closest one.
	BestStart bool
	// SuccessorJumps: in the linear phase, look at the whole successor list
	// of a node and jump to its last entry, i.e. r nodes per step instead of 1.
	SuccessorJumps bool
}

// AllOptions enables every improvement: the default of the client.
var AllOptions = LookupOptions{Piggyback: true, BestStart: true, SuccessorJumps: true}

// Node is the state of a node of the merged protocol. Compared with
// chord.Node, FingerTable is replaced by Buckets.
type Node struct {
	Self        NodeRef
	Successors  []NodeRef // as in chord: never empty, at most nrSuccessors
	Predecessor *NodeRef  // nil when unknown
	// Buckets[i] holds up to k nodes whose XOR distance from us is in
	// [2^i, 2^(i+1)), i.e. whose ID shares exactly 159-i leading bits with
	// ours. Each bucket is ordered from least to most recently seen, as in
	// the Kademlia paper (§2.2): the head is the first candidate for eviction.
	Buckets [keySpaceNrBits][]NodeRef

	nrSuccessors int
	k            int // bucket size, and number of nodes returned by FindClosest
	alpha        int // parallel queries per round of a lookup
	options      LookupOptions

	refreshIndex             int // the bucket Refresh refreshed last
	refreshTicks             int // Refresh calls since the current round of buckets started
	stabilizeInterval        time.Duration
	refreshInterval          time.Duration // --tff: replaces fix_fingers
	checkPredecessorInterval time.Duration

	// pinging holds the addresses of bucket heads we are currently pinging
	// to decide whether to evict them, so that a burst of new contacts for a
	// full bucket triggers one ping, not one per contact.
	pinging map[string]bool

	// OnPredecessorNotify: as in chord.Node (key handover).
	OnPredecessorNotify func(predecessor NodeRef)

	lock sync.Mutex
}

// NewNode builds a node that is not yet in a ring; Create or Join must follow.
// As in chord.NewNode the node is returned LOCKED, so that RPCs arriving
// before Create/Join wait until the successor is set.
func NewNode(address, port string, id *big.Int, stabilizeIntervalMs, refreshIntervalMs, checkPredecessorIntervalMs, nrSuccessors, k, alpha int, options LookupOptions) *Node {
	addressAndPort := address + ":" + port
	if id == nil {
		id = chord.Hash(addressAndPort)
	}
	node := &Node{
		Self:                     NodeRef{AddressAndPort: addressAndPort, ID: id},
		Successors:               make([]NodeRef, 1, nrSuccessors),
		nrSuccessors:             nrSuccessors,
		k:                        k,
		alpha:                    alpha,
		options:                  options,
		refreshIndex:             keySpaceNrBits, // the first Refresh decrements it to the top bucket, 159
		stabilizeInterval:        time.Duration(stabilizeIntervalMs) * time.Millisecond,
		refreshInterval:          time.Duration(refreshIntervalMs) * time.Millisecond,
		checkPredecessorInterval: time.Duration(checkPredecessorIntervalMs) * time.Millisecond,
		pinging:                  map[string]bool{},
	}
	node.lock.Lock()
	log.Printf("Node created with ID %s at %s (k=%d, alpha=%d, options=%+v)", id.Text(16), addressAndPort, k, alpha, options)
	return node
}

// Create starts a new ring with this node alone in it. There is no finger
// table to initialise: the buckets start empty (we know nobody), and the
// successor is ourselves, so we own every key.
func (n *Node) Create() (cleanup func(), err error) {
	defer n.lock.Unlock()
	n.Predecessor = nil
	n.Successors = []NodeRef{n.Self}
	return startRecurringTasks(n), nil
}

// Join enters the ring of existingNode, whose ID is not known yet.
//
//  1. A Ping gives us the bootstrap node's ID (the XOR lookup needs it) and
//     puts us in its buckets.
//  2. A lookup for our own ID, started from the bootstrap node, finds our
//     successor, exactly like Chord's join. Its Kademlia phase is also the
//     "lookup for its own ID" with which a Kademlia node joins (paper §2.3):
//     every node it contacts goes into our buckets, and every node it queries
//     learns about us.
//
// As in chord.Join the lock is held throughout (no one knows us yet), so the
// lookup runs as a plain function and the buckets are filled afterwards.
func (n *Node) Join(existingNode NodeRef) (cleanup func(), err error) {
	defer n.lock.Unlock()
	n.Predecessor = nil

	pingReply := PingReply{}
	if err := chord.Call(existingNode.AddressAndPort, "Node.Ping", &PingArgs{Sender: &n.Self}, &pingReply); err != nil {
		return nil, fmt.Errorf("joining via %s: %w", existingNode.AddressAndPort, err)
	}
	// Join's lookup must not consider us a candidate: we are not in the
	// ring yet, so local is nil and the shortlist starts from the bootstrap.
	result, err := runLookup(n.Self, nil, []NodeRef{pingReply.Self}, n.Self.ID, n.k, n.alpha, n.options, true)
	if err != nil {
		return nil, fmt.Errorf("joining via %s: %w", existingNode.AddressAndPort, err)
	}
	// Same best-effort duplicate-ID check as chord.Join (see the comment
	// there): the owner of our own ID must not already have that ID, unless
	// it is this very node restarted at the same address.
	if result.owner.ID.Cmp(n.Self.ID) == 0 && result.owner.AddressAndPort != n.Self.AddressAndPort {
		return nil, fmt.Errorf("%w by %s (ID %s)", chord.ErrIDInUse, result.owner.AddressAndPort, n.Self.ID.Text(16))
	}
	n.Successors = []NodeRef{*result.owner}
	// Full buckets are not an issue here: they are all empty.
	for _, contact := range append(result.contacted, pingReply.Self) {
		n.observeLocked(contact)
	}
	return startRecurringTasks(n), nil
}

// Stabilize is chord's Stabilize (see chord.Node.Stabilize for the four
// steps); the only addition is that the nodes it hears about go into the
// buckets, so that the nodes closest to us in XOR are always known.
func (n *Node) Stabilize() error {
	n.lock.Lock()
	successors := append([]NodeRef(nil), n.Successors...)
	n.lock.Unlock()

	successor, neighbors, found := n.firstLiveNode(successors)
	if !found {
		n.lock.Lock()
		n.Successors = []NodeRef{n.Self}
		n.lock.Unlock()
		return fmt.Errorf("all %d successors are unreachable", len(successors))
	}

	if x := neighbors.Predecessor; x != nil && chord.InInterval(n.Self.ID, successor.ID, x.ID, false) {
		xNeighbors := GetNeighborsReply{}
		if err := chord.Call(x.AddressAndPort, "Node.GetNeighbors", &GetNeighborsArgs{Sender: &n.Self}, &xNeighbors); err == nil {
			successor, neighbors = *x, xNeighbors
		}
	}

	newSuccessors := []NodeRef{successor}
	for _, s := range neighbors.Successors {
		if len(newSuccessors) == n.nrSuccessors || s.ID.Cmp(n.Self.ID) == 0 {
			break
		}
		newSuccessors = append(newSuccessors, s)
	}
	n.lock.Lock()
	n.Successors = newSuccessors
	n.lock.Unlock()
	n.observeAll(newSuccessors)

	return chord.Call(successor.AddressAndPort, "Node.Notify", &NotifyArgs{Node: n.Self}, &NotifyReply{})
}

// firstLiveNode returns the first candidate that answers GetNeighbors, with
// its reply. Dead candidates are dropped from the buckets.
func (n *Node) firstLiveNode(candidates []NodeRef) (NodeRef, GetNeighborsReply, bool) {
	for _, candidate := range candidates {
		reply := GetNeighborsReply{}
		if err := chord.Call(candidate.AddressAndPort, "Node.GetNeighbors", &GetNeighborsArgs{Sender: &n.Self}, &reply); err == nil {
			return candidate, reply, true
		}
		n.forget(candidate)
	}
	return NodeRef{}, GetNeighborsReply{}, false
}

// Notify is chord's Notify, plus: the notifying node goes into a bucket.
func (n *Node) Notify(node NodeRef) error {
	n.lock.Lock()
	if n.Predecessor == nil || chord.InInterval(n.Predecessor.ID, n.Self.ID, node.ID, false) {
		n.Predecessor = &node
	}
	isPredecessor := n.Predecessor.ID.Cmp(node.ID) == 0 && node.ID.Cmp(n.Self.ID) != 0
	hook := n.OnPredecessorNotify
	n.lock.Unlock()
	n.observe(node)
	if isPredecessor && hook != nil {
		go hook(node)
	}
	return nil
}

// CheckPredecessor is chord's CheckPredecessor, using Ping as the probe. A
// dead predecessor is also dropped from the buckets.
func (n *Node) CheckPredecessor() error {
	n.lock.Lock()
	predecessor := n.Predecessor
	n.lock.Unlock()
	if predecessor == nil {
		return nil
	}
	if err := chord.Call(predecessor.AddressAndPort, "Node.Ping", &PingArgs{Sender: &n.Self}, &PingReply{}); err != nil {
		n.lock.Lock()
		if n.Predecessor == predecessor {
			n.Predecessor = nil
		}
		n.lock.Unlock()
		n.forget(*predecessor)
	}
	return nil
}

// State is a snapshot of the routing state, for PrintState and the benchmark.
type State struct {
	Self        NodeRef
	Successors  []NodeRef
	Predecessor *NodeRef
	Buckets     [keySpaceNrBits][]NodeRef
}

// State returns copies of the routing state, taken under the lock.
func (n *Node) State() State {
	n.lock.Lock()
	defer n.lock.Unlock()
	state := State{Self: n.Self, Successors: append([]NodeRef(nil), n.Successors...)}
	for i := range n.Buckets {
		state.Buckets[i] = append([]NodeRef(nil), n.Buckets[i]...)
	}
	if n.Predecessor != nil {
		p := *n.Predecessor
		state.Predecessor = &p
	}
	return state
}

// neighbors returns copies of the predecessor and of the successor list.
// The caller must hold the lock.
func (n *Node) neighborsLocked() (*NodeRef, []NodeRef) {
	var predecessor *NodeRef
	if n.Predecessor != nil {
		p := *n.Predecessor
		predecessor = &p
	}
	return predecessor, append([]NodeRef(nil), n.Successors...)
}

// startRecurringTasks starts stabilize, refresh (in place of fix_fingers)
// and check_predecessor, each on its own ticker, as in the chord package.
func startRecurringTasks(n *Node) (cleanup func()) {
	tickers := []*time.Ticker{
		time.NewTicker(n.stabilizeInterval),
		time.NewTicker(n.refreshInterval),
		time.NewTicker(n.checkPredecessorInterval),
	}
	tasks := []func() error{n.Stabilize, n.Refresh, n.CheckPredecessor}
	for i := range tickers {
		go func(ticker *time.Ticker, task func() error) {
			for range ticker.C {
				task() // a failed round is retried at the next tick
			}
		}(tickers[i], tasks[i])
	}
	return func() {
		for _, ticker := range tickers {
			ticker.Stop()
		}
	}
}

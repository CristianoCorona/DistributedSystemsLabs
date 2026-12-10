package main

import (
	"math/big"
	"sync"
	"fmt"
)

const m = 160 // number of bits in the hash function output

// Information needed to indentify and contact a Chord node
type NodeRef struct {
	// Concatenation of ip and port: "<IP>:<Port>"
	Address string
	ID *big.Int
}

// The state of a Chord node
type Node struct {
	mu 		sync.Mutex // to protect concurrent access to the node's state
	SelfRef     NodeRef
	Successors  []NodeRef
	Predecessor *NodeRef
	FingerTable []NodeRef
	next int // next finger index for fixFingers

	Files       map[string]string
}

func (r NodeRef) String() string {
	return fmt.Sprintf("%040x  %s", r.ID, r.Address)
}

func (r NodeRef) Equals(other NodeRef) bool {
	return r.ID.Cmp(other.ID) == 0
}

// NewNode allocates a node. Call create() or join() afterwards.
func NewNode(address string, id *big.Int, r int) *Node {
	self := NodeRef{Address: address, ID: id}
	return &Node{
		SelfRef:     self,
		Successors:  make([]NodeRef, r),
		FingerTable: make([]NodeRef, m+1),
		next:        0,
		Files:       make(map[string]string),
	}
}

// create starts a new ring: predecessor = nil, every successor and finger = self.
func (n *Node) create() {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.Predecessor = nil
	for i := range n.Successors {
		n.Successors[i] = n.SelfRef
	}
	for i := 1; i <= m; i++ {
		n.FingerTable[i] = n.SelfRef
	}
}


func (n *Node) join (existing NodeRef) error {
	//initialize create so that no node is ever empty
	n.create()

	// Remote work happens WITHOUT holding the lock.
	succ, err := find(n.SelfRef.ID, existing) // defined in lookup.go
	if err != nil {
		return fmt.Errorf("join via %s: %w", existing.Address, err)
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	n.Predecessor = nil
	n.Successors[0] = succ
	n.FingerTable[1] = succ
	return nil
}

// ---- Thread-safe accessors (copies, so callers can use them after unlock) ----

func (n *Node) successor() NodeRef {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.Successors[0]
}

func (n *Node) successorList() []NodeRef {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]NodeRef, len(n.Successors))
	copy(out, n.Successors)
	return out
}

func (n *Node) predecessor() *NodeRef {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.Predecessor == nil {
		return nil
	}
	p := *n.Predecessor
	return &p
}

func (n *Node) fingers() []NodeRef {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]NodeRef, len(n.FingerTable))
	copy(out, n.FingerTable)
	return out
}


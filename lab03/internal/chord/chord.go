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

// Information needed to indentify and contact a Chord node
type NodeRef struct {
	// Concatenation of ip and port: "<IP>:<Port>"
	AddressAndPort string
	ID             *big.Int
}

// The state of a Chord node
type Node struct {
	Self        NodeRef
	Successors  []NodeRef
	Predecessor *NodeRef
	FingerTable []NodeRef

	Files map[string]string

	currentFingerUpdateIndex int
	stabilizeInterval        time.Duration
	fixFingerInterval        time.Duration
	checkPredecessorInterval time.Duration

	lock sync.Mutex
}

var keySpaceNrBits int = 160
var maxSteps int = 100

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
		Successors:               make([]NodeRef, nrSuccessors),
		Predecessor:              nil,
		FingerTable:              make([]NodeRef, keySpaceNrBits+1),
		Files:                    make(map[string]string),
		currentFingerUpdateIndex: 0,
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

func (n *Node) Create() (cleanup func(), err error) {
	defer n.lock.Unlock()
	log.Printf("Creating new Chord ring with node %s", n.Self.AddressAndPort)
	n.Predecessor = nil
	n.Successors[0] = n.Self
	cleanup = startRecurringTasks(n)
	return cleanup, nil
}

func (n *Node) Join(existingNode NodeRef) (cleanup func(), err error) {
	defer n.lock.Unlock()
	log.Printf("Joining Chord ring via node %s", existingNode.AddressAndPort)
	n.Predecessor = nil

	successor, err := findSuccessorFrom(existingNode, n.Self.ID)
	if err != nil {
		return nil, fmt.Errorf("joining via %s: %w", existingNode.AddressAndPort, err)
	}
	n.Successors[0] = *successor
	cleanup = startRecurringTasks(n)
	return cleanup, nil
}

func (n *Node) Stabilize() error {
	n.lock.Lock()
	successor := n.Successors[0]
	n.lock.Unlock()
	args := GetPredecessorArgs{}
	reply := GetPredecessorReply{}
	err := Call(successor.AddressAndPort, "Node.GetPredecessor", &args, &reply)
	if err != nil {
		return err
	}
	successorsPredecessor := reply.Predecessor
	n.lock.Lock()
	if n.Successors[0].ID.Cmp(successor.ID) != 0 {
		n.lock.Unlock()
		return nil // Successor has changed during the RPC call, so we abort this stabilization round
	}
	successor = n.Successors[0]

	if successorsPredecessor != nil && inInterval(n.Self.ID, successor.ID, successorsPredecessor.ID, false) {
		n.Successors[0] = *successorsPredecessor
		successor = n.Successors[0]
	}
	n.lock.Unlock()
	notifyArgs := NotifyArgs{Node: n.Self}
	notifyReply := NotifyReply{}
	err = Call(successor.AddressAndPort, "Node.Notify", &notifyArgs, &notifyReply)
	if err != nil {
		return err
	}
	return nil
}

func (n *Node) Notify(node NodeRef) error {
	n.lock.Lock()
	defer n.lock.Unlock()
	if n.Predecessor == nil || inInterval(n.Predecessor.ID, n.Self.ID, node.ID, false) {
		n.Predecessor = &node
	}
	return nil
}

var two = big.NewInt(2)
var ringSize = new(big.Int).Exp(two, big.NewInt(int64(keySpaceNrBits)), nil)

func (n *Node) FixFingers() error {
	n.lock.Lock()
	n.currentFingerUpdateIndex++
	if n.currentFingerUpdateIndex > keySpaceNrBits {
		n.currentFingerUpdateIndex = 1
	}
	index := n.currentFingerUpdateIndex
	fingerOffset := new(big.Int).Exp(two, big.NewInt(int64(index-1)), nil)
	idPlusFingerOffset := new(big.Int).Add(n.Self.ID, fingerOffset)
	fingerID := new(big.Int).Mod(idPlusFingerOffset, ringSize)
	n.lock.Unlock()

	successor, err := n.FindSuccessorIterative(fingerID)
	if err != nil {
		return err
	}
	n.lock.Lock()
	n.FingerTable[index] = *successor
	n.lock.Unlock()
	return nil
}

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
		if n.Predecessor == predecessor {
			n.Predecessor = nil
		}
		n.lock.Unlock()
	}
	return nil
}

func (n *Node) FindSuccessorIterative(id *big.Int) (*NodeRef, error) {
	log.Printf("FindSuccessorIterative called with ID %s on node %s (%s)", id.Text(16), n.Self.AddressAndPort, n.Self.ID.Text(16))
	successor, closestPrecedingNode, err := n.FindSuccessor(id)
	if err != nil {
		return nil, err
	}
	if successor != nil {
		return successor, nil
	}
	return findSuccessorFrom(*closestPrecedingNode, id)
}

var errTooManySteps = errors.New("lookup did not converge")

func findSuccessorFrom(start NodeRef, id *big.Int) (*NodeRef, error) {
	closest := start
	for steps := 0; steps < maxSteps; steps++ {
		args := FindSuccessorArgs{ID: id}
		reply := FindSuccessorReply{}
		if err := Call(closest.AddressAndPort, "Node.FindSuccessor", &args, &reply); err != nil {
			return nil, err
		}
		if reply.Successor != nil {
			log.Printf("findSuccessorFrom found successor %s (%s) for ID %s", reply.Successor.AddressAndPort, reply.Successor.ID.Text(16), id.Text(16))
			return reply.Successor, nil
		}
		if reply.ClosestPrecedingNode == nil {
			return nil, fmt.Errorf("%s returned neither a successor nor a next hop", closest.AddressAndPort)
		}
		closest = *reply.ClosestPrecedingNode
	}
	return nil, fmt.Errorf("%w after %d steps for ID %s", errTooManySteps, maxSteps, id.Text(16))
}

func (n *Node) FindSuccessor(id *big.Int) (successor *NodeRef, closestPrecedingNode *NodeRef, err error) {
	n.lock.Lock()
	defer n.lock.Unlock()
	if inInterval(n.Self.ID, n.Successors[0].ID, id, true) {
		found := n.Successors[0]
		return &found, nil, nil
	}
	closest := n.closestPrecedingNode(id)
	return nil, &closest, nil
}

func (n *Node) closestPrecedingNode(id *big.Int) NodeRef {
	for i := keySpaceNrBits; i >= 1; i-- {
		finger := n.FingerTable[i]
		if finger.ID != nil && inInterval(n.Self.ID, id, finger.ID, false) {
			return finger
		}
	}
	return n.Successors[0]
}

func Hash(addressAndPort string) *big.Int {
	hasher := sha1.New()
	hasher.Write([]byte(addressAndPort))
	return new(big.Int).SetBytes(hasher.Sum(nil))
}

func (n *Node) GetPredecessor() *NodeRef {
	n.lock.Lock()
	defer n.lock.Unlock()
	if n.Predecessor == nil {
		return nil
	}
	predecessor := *n.Predecessor
	return &predecessor
}

type State struct {
	Self        NodeRef
	Successors  []NodeRef
	Predecessor *NodeRef
	FingerTable []NodeRef
}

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

func inInterval(start, end, id *big.Int, inclusiveEnd bool) bool {
	if end.Cmp(start) > 0 {
		return (start.Cmp(id) < 0 && id.Cmp(end) < 0) || (inclusiveEnd && id.Cmp(end) == 0)
	} else {
		return start.Cmp(id) < 0 || id.Cmp(end) < 0 || (inclusiveEnd && id.Cmp(end) == 0)
	}
}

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

func (n *NodeRef) NodeInformation() string {
	return n.AddressAndPort + " (" + n.ID.Text(16) + ")"
}

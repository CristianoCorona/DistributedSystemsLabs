package chord

import (
	"crypto/sha1"
	"math"
	"math/big"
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
}

var keySpaceNrBits int = 160

func call(addressAndPort string, method string, args interface{}, reply interface{}) error {
	return nil
}

func NewNode(address, port string, id *big.Int, stabilizeIntervalMs, fixFingerIntervalMs, checkPredecessorIntervalMs, nrSuccessors int) *Node {
	addressAndPort := address + ":" + port
	if id == nil {
		id = hash(addressAndPort)
	}
	return &Node{
		Self: NodeRef{
			AddressAndPort: addressAndPort,
			ID:             id,
		},
		Successors:  make([]NodeRef, nrSuccessors),
		Predecessor: nil,
		FingerTable: make([]NodeRef, keySpaceNrBits),
		Files:       make(map[string]string),
	}
}

func (n *Node) Create() error {
	n.Predecessor = nil
	n.Successors[0] = n.Self
	return nil
}

func (n *Node) Join(existingNode NodeRef) error {
	n.Predecessor = nil

	args := FindSuccessorArgs{ID: n.Self.ID}
	reply := FindSuccessorReply{}
	err := call(existingNode.AddressAndPort, "Node.FindSuccessor", &args, &reply)
	if err != nil {
		return err
	}
	n.Successors[0] = reply.Successor
	return nil
}

func (n *Node) Stabilize() error {
	args := GetPredecessorArgs{}
	reply := GetPredecessorReply{}
	err := call(n.Successors[0].AddressAndPort, "Node.GetPredecessor", &args, &reply)
	if err != nil {
		return err
	}
	successorsPredecessor := reply.Predecessor
	if successorsPredecessor != nil && inInterval(n.Self.ID, n.Successors[0].ID, successorsPredecessor.ID, false) {
		n.Successors[0] = *successorsPredecessor
	}
	notifyArgs := NotifyArgs{Node: n.Self}
	notifyReply := NotifyReply{}
	err = call(n.Successors[0].AddressAndPort, "Node.Notify", &notifyArgs, &notifyReply)
	if err != nil {
		return err
	}
	return nil
}

func (n *Node) Notify(node NodeRef) error {
	if n.Predecessor == nil || inInterval(n.Predecessor.ID, n.Self.ID, node.ID, false) {
		n.Predecessor = &node
	}
	return nil
}

func (n *Node) FixFingers() error {
	n.currentFingerUpdateIndex++
	if n.currentFingerUpdateIndex > keySpaceNrBits {
		n.currentFingerUpdateIndex = 1
	}
	fingerOffset, _ := big.NewFloat(math.Pow(2, float64(n.currentFingerUpdateIndex-1))).Int(nil)
	fingerOffset.Add(n.Self.ID, fingerOffset)
	successor, err := n.FindSuccessor(fingerOffset)
	if err != nil {
		return err
	}
	n.FingerTable[n.currentFingerUpdateIndex] = successor
	return nil
}

func (n *Node) CheckPredecessor() error {
	return nil
}

func (n *Node) FindSuccessor(id *big.Int) (NodeRef, error) {
	return NodeRef{}, nil
}

func hash(addressAndPort string) *big.Int {
	hasher := sha1.New()
	hasher.Write([]byte(addressAndPort))
	return new(big.Int).SetBytes(hasher.Sum(nil))
}

func (n *Node) GetPredecessor() *NodeRef {
	return n.Predecessor
}

func inInterval(start, end, id *big.Int, inclusiveEnd bool) bool {
	if end.Cmp(start) > 0 {
		return (start.Cmp(id) < 0 && id.Cmp(end) < 0) || (inclusiveEnd && id.Cmp(end) == 0)
	} else {
		return start.Cmp(id) < 0 || id.Cmp(end) < 0 || (inclusiveEnd && id.Cmp(end) == 0)
	}
}

package chord

// This file is the network side of the chord package: the argument and reply
// types of every RPC, the Call helper that makes an RPC, and the NodeRPC
// handlers that serve them. The handlers only translate between RPC types and
// Node methods; all the protocol logic and all the locking are in chord.go.
//
// Transport: net/rpc, which encodes values with encoding/gob over TCP. gob
// only sends exported fields, which is why every field below is capitalised,
// and it can send *big.Int values as they are.

import (
	"fmt"
	"math/big"
	"net"
	"net/rpc"
	"time"
)

// FindSuccessorArgs asks a node for one step of a lookup for ID.
type FindSuccessorArgs struct {
	ID *big.Int
}

// FindSuccessorReply carries exactly one non-nil field: the owner of the ID
// if the node knows it, otherwise the next node to ask.
type FindSuccessorReply struct {
	Successor            *NodeRef
	ClosestPrecedingNode *NodeRef
}

// GetPredecessorArgs is empty: net/rpc requires an argument value anyway.
type GetPredecessorArgs struct {
}

// GetPredecessorReply holds the node's predecessor, nil if unknown.
type GetPredecessorReply struct {
	Predecessor *NodeRef
}

// GetNeighborsArgs is empty, as GetPredecessorArgs.
type GetNeighborsArgs struct {
}

// GetNeighborsReply holds what Stabilize needs from a successor in one round
// trip: its predecessor (to detect a node that joined in between) and its
// successor list (to build our own).
type GetNeighborsReply struct {
	Predecessor *NodeRef
	Successors  []NodeRef
}

// NotifyArgs carries the node that thinks it is the receiver's predecessor.
type NotifyArgs struct {
	Node NodeRef
}

// NotifyReply is empty: Notify has nothing to return.
type NotifyReply struct {
}

// NodeRPC is the receiver registered with net/rpc under the name "Node", so
// its methods are called as "Node.FindSuccessor" and so on. It wraps Node
// instead of registering Node itself because net/rpc expects every exported
// method of the registered value to have the RPC signature, and Node has
// many exported methods that are not RPCs.
type NodeRPC struct {
	node *Node
}

// rpcTimeout bounds a whole RPC: dialling, sending and waiting for the reply.
// Without it, a call to a crashed or unreachable machine could block a
// periodic task (or the user's Lookup) for the OS's TCP timeout, minutes.
// 500 ms is plenty on a LAN or within one cloud region, and short enough that
// failure detection keeps up with stabilize intervals of a second or so.
// Nodes in different regions (round trips of 100-300 ms) need more: the
// client's --rt flag changes it through SetRPCTimeout.
var rpcTimeout = 500 * time.Millisecond

// SetRPCTimeout changes the deadline of every later Call. It must be called
// before the node starts (before the RPC server, Create or Join), because
// rpcTimeout is read without a lock by every goroutine that sends an RPC.
func SetRPCTimeout(timeout time.Duration) {
	rpcTimeout = timeout
}

// Call invokes method on the node at addressAndPort and waits for the reply,
// so that a remote operation looks like a local function call (the helper
// suggested by the assignment). It opens a new connection for every call:
// simpler than caching connections, and a dead node never leaves a broken
// connection behind. It is exported because the client and the filestore
// package use it too, so every RPC in the program has the same deadline.
func Call(addressAndPort, method string, args, reply interface{}) error {
	conn, err := net.DialTimeout("tcp", addressAndPort, rpcTimeout)
	if err != nil {
		return fmt.Errorf("dialing %s for %s: %w", addressAndPort, method, err)
	}
	// SetDeadline covers both reads and writes on the connection: the reply
	// must arrive within rpcTimeout of the dial.
	if err := conn.SetDeadline(time.Now().Add(rpcTimeout)); err != nil {
		conn.Close()
		return fmt.Errorf("setting deadline for %s: %w", method, err)
	}

	client := rpc.NewClient(conn)
	defer client.Close() // also closes conn

	if err := client.Call(method, args, reply); err != nil {
		return fmt.Errorf("calling %s on %s: %w", method, addressAndPort, err)
	}
	return nil
}

// FindSuccessor serves one step of another node's iterative lookup.
func (n *NodeRPC) FindSuccessor(args *FindSuccessorArgs, reply *FindSuccessorReply) error {
	successor, closestPrecedingNode, err := n.node.FindSuccessor(args.ID)
	if err != nil {
		return err
	}
	reply.Successor = successor
	reply.ClosestPrecedingNode = closestPrecedingNode
	return nil
}

// GetPredecessor returns our predecessor. CheckPredecessor also uses it as a
// ping: any answer means we are alive.
func (n *NodeRPC) GetPredecessor(args *GetPredecessorArgs, reply *GetPredecessorReply) error {
	reply.Predecessor = n.node.GetPredecessor()
	return nil
}

// GetNeighbors returns our predecessor and successor list (see
// GetNeighborsReply).
func (n *NodeRPC) GetNeighbors(args *GetNeighborsArgs, reply *GetNeighborsReply) error {
	reply.Predecessor, reply.Successors = n.node.Neighbors()
	return nil
}

// Notify is called by the node that believes it is our predecessor, at the
// end of its Stabilize.
func (n *NodeRPC) Notify(args *NotifyArgs, reply *NotifyReply) error {
	err := n.node.Notify(args.Node)
	if err != nil {
		return err
	}
	return nil
}

// RegisterRPC registers the Chord RPCs of node with server, under the name
// "Node". The client registers the filestore RPCs on the same server, so a
// node needs a single listening port for both.
func RegisterRPC(server *rpc.Server, node *Node) error {
	return server.RegisterName("Node", &NodeRPC{node: node})
}

package chordkad

// The RPCs of the merged protocol. They are registered under the name "Node"
// like chord's, and GetNeighbors and Notify have chord's shape, so the shared
// code (chord.Call, the file store) works unchanged. A node of this package
// cannot join a ring of chord nodes, of course: FindSuccessor is replaced by
// FindClosest.
//
// Every request carries its Sender, because in Kademlia every message a node
// receives is a chance to update its buckets (paper §2.2).

import (
	"math/big"
	"net/rpc"
)

// FindClosestArgs is Kademlia's FIND_NODE: "which nodes do you know closest
// to Target?".
type FindClosestArgs struct {
	Sender *NodeRef
	Target *big.Int
}

// FindClosestReply carries the k closest known nodes and, piggybacked, the
// responder's ring neighbours (see LookupOptions.Piggyback).
type FindClosestReply struct {
	Self        NodeRef
	Closest     []NodeRef
	Predecessor *NodeRef
	Successors  []NodeRef
}

// PingArgs and PingReply: Kademlia's PING, also used by CheckPredecessor and
// by Join to learn the bootstrap node's ID.
type PingArgs struct {
	Sender *NodeRef
}
type PingReply struct {
	Self NodeRef
}

// GetNeighborsArgs and GetNeighborsReply: as in chord, plus Sender.
type GetNeighborsArgs struct {
	Sender *NodeRef
}
type GetNeighborsReply struct {
	Predecessor *NodeRef
	Successors  []NodeRef
}

// NotifyArgs and NotifyReply: as in chord (Node is the sender).
type NotifyArgs struct {
	Node NodeRef
}
type NotifyReply struct{}

// NodeRPC is the receiver registered with net/rpc.
type NodeRPC struct {
	node *Node
}

// observeSender adds the sender of a request to our buckets.
func (r *NodeRPC) observeSender(sender *NodeRef) {
	if sender != nil {
		r.node.observe(*sender)
	}
}

// FindClosest answers with the k nodes we know closest to the target.
func (r *NodeRPC) FindClosest(args *FindClosestArgs, reply *FindClosestReply) error {
	r.observeSender(args.Sender)
	r.node.lock.Lock()
	*reply = r.node.localReplyLocked(args.Target)
	r.node.lock.Unlock()
	return nil
}

// Ping answers with our NodeRef.
func (r *NodeRPC) Ping(args *PingArgs, reply *PingReply) error {
	r.observeSender(args.Sender)
	reply.Self = r.node.Self
	return nil
}

// GetNeighbors returns our predecessor and successor list.
func (r *NodeRPC) GetNeighbors(args *GetNeighborsArgs, reply *GetNeighborsReply) error {
	r.observeSender(args.Sender)
	r.node.lock.Lock()
	reply.Predecessor, reply.Successors = r.node.neighborsLocked()
	r.node.lock.Unlock()
	return nil
}

// Notify is called by the node that believes it is our predecessor.
func (r *NodeRPC) Notify(args *NotifyArgs, reply *NotifyReply) error {
	return r.node.Notify(args.Node)
}

// RegisterRPC registers the RPCs of node with server under the name "Node".
func RegisterRPC(server *rpc.Server, node *Node) error {
	return server.RegisterName("Node", &NodeRPC{node: node})
}

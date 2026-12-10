package chord

import (
	"fmt"
	"math/big"
	"net"
	"net/rpc"
	"time"
)

type FindSuccessorArgs struct {
	ID *big.Int
}

type FindSuccessorReply struct {
	Successor            *NodeRef
	ClosestPrecedingNode *NodeRef
}

type GetPredecessorArgs struct {
}

type GetPredecessorReply struct {
	Predecessor *NodeRef
}

type GetNeighborsArgs struct {
}

type GetNeighborsReply struct {
	Predecessor *NodeRef
	Successors  []NodeRef
}

type NotifyArgs struct {
	Node NodeRef
}

type NotifyReply struct {
}

type NodeRPC struct {
	node *Node
}

const rpcTimeout = 500 * time.Millisecond

func Call(addressAndPort, method string, args, reply interface{}) error {
	conn, err := net.DialTimeout("tcp", addressAndPort, rpcTimeout)
	if err != nil {
		return fmt.Errorf("dialing %s for %s: %w", addressAndPort, method, err)
	}
	if err := conn.SetDeadline(time.Now().Add(rpcTimeout)); err != nil {
		conn.Close()
		return fmt.Errorf("setting deadline for %s: %w", method, err)
	}

	client := rpc.NewClient(conn)
	defer client.Close()

	if err := client.Call(method, args, reply); err != nil {
		return fmt.Errorf("calling %s on %s: %w", method, addressAndPort, err)
	}
	return nil
}

func (n *NodeRPC) FindSuccessor(args *FindSuccessorArgs, reply *FindSuccessorReply) error {
	successor, closestPrecedingNode, err := n.node.FindSuccessor(args.ID)
	if err != nil {
		return err
	}
	reply.Successor = successor
	reply.ClosestPrecedingNode = closestPrecedingNode
	return nil
}

func (n *NodeRPC) GetPredecessor(args *GetPredecessorArgs, reply *GetPredecessorReply) error {
	reply.Predecessor = n.node.GetPredecessor()
	return nil
}

func (n *NodeRPC) GetNeighbors(args *GetNeighborsArgs, reply *GetNeighborsReply) error {
	reply.Predecessor, reply.Successors = n.node.Neighbors()
	return nil
}

func (n *NodeRPC) Notify(args *NotifyArgs, reply *NotifyReply) error {
	err := n.node.Notify(args.Node)
	if err != nil {
		return err
	}
	return nil
}

func RegisterRPC(server *rpc.Server, node *Node) error {
	return server.RegisterName("Node", &NodeRPC{node: node})
}

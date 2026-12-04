package chord

import (
	"math/big"
)

type FindSuccessorArgs struct {
	ID *big.Int
}

type FindSuccessorReply struct {
	Successor NodeRef
}

type GetPredecessorArgs struct {
}

type GetPredecessorReply struct {
	Predecessor *NodeRef
}

type NotifyArgs struct {
	Node NodeRef
}

type NotifyReply struct {
}

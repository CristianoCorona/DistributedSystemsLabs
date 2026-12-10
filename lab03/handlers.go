package main

import (
	"math/big"
	"errors"
	"log"
	"net"
	"net/rpc"
	"time"

)

// ---------------------------------------------------------------------------
// Request / reply types. Fields must be exported so gob can encode them.
// ---------------------------------------------------------------------------

type Empty struct{}

type FindSuccessorArgs struct {
	ID *big.Int
}

type FindSuccessorReply struct {
	Found bool    // true: Node is the successor of ID
	Node  NodeRef // false: Node is a closer node to continue the search at
}

type PredecessorReply struct {
	Has  bool // false if the predecessor is unknown (nil)
	Node NodeRef
}

type SuccessorListReply struct {
	Successors []NodeRef
}

type NotifyArgs struct {
	Node NodeRef
}

type StoreArgs struct {
	Name    string
	Content string
}

type GetArgs struct {
	Name string
}

type GetReply struct {
	Found   bool
	Content string
}

// ---------------------------------------------------------------------------
// Handlers: called by OTHER nodes. They read/modify local state only
// (the one exception is the file hand-off in Notify, done in a goroutine).
// net/rpc requires the form: func (t *T) Name(args *A, reply *R) error
// ---------------------------------------------------------------------------

// Ping is used by check_predecessor (and anyone else) to see if it's alive.
func (c *ChordRPC) Ping(args *Empty, reply *Empty) error {
	return nil
}

// FindSuccessor is one step of the iterative lookup (handout pseudocode):
// if id ∈ (n, successor] we know the answer, otherwise suggest a closer node.
func (c *ChordRPC) FindSuccessor(args *FindSuccessorArgs, reply *FindSuccessorReply) error {
	n := c.node
	n.mu.Lock()
	self := n.SelfRef
	succ := n.Successors[0]
	pred := n.Predecessor
	n.mu.Unlock()

	// Shortcut: if we know our predecessor and id ∈ (pred, n], we own it.
	if pred != nil && between(args.ID, pred.ID, self.ID, true) {
		reply.Found, reply.Node = true, self
		return nil
	}
	if between(args.ID, self.ID, succ.ID, true) {
		reply.Found, reply.Node = true, succ
		return nil
	}
	reply.Found, reply.Node = false, n.closestPrecedingNode(args.ID)
	return nil
}

// GetPredecessor is used by stabilize: "x = successor.predecessor".
func (c *ChordRPC) GetPredecessor(args *Empty, reply *PredecessorReply) error {
	if p := c.node.predecessor(); p != nil {
		reply.Has, reply.Node = true, *p
	}
	return nil
}

// GetSuccessorList is used by stabilize to reconcile successor lists.
func (c *ChordRPC) GetSuccessorList(args *Empty, reply *SuccessorListReply) error {
	reply.Successors = c.node.successorList()
	return nil
}

// Notify: args.Node thinks it might be our predecessor (Fig. 6).
func (c *ChordRPC) Notify(args *NotifyArgs, reply *Empty) error {
	n := c.node
	candidate := args.Node

	n.mu.Lock()
	accepted := false
	if n.Predecessor == nil || between(candidate.ID, n.Predecessor.ID, n.SelfRef.ID, false) {
		n.Predecessor = &candidate
		accepted = true
	}
	n.mu.Unlock()

	// A new predecessor now owns some of our keys (Fig. 7c): hand them over.
	// Done in the background so the notifier isn't kept waiting.
	if accepted && !candidate.Equals(n.SelfRef) {
		go n.handOffFiles(candidate)
	}
	return nil
}

// Store saves a file on this node. The caller has already looked up that we're the owner.
func (c *ChordRPC) Store(args *StoreArgs, reply *Empty) error {
	n := c.node
	n.mu.Lock()
	n.Files[args.Name] = args.Content
	n.mu.Unlock()
	return nil
}

// Get returns a stored file, if we have it.
func (c *ChordRPC) Get(args *GetArgs, reply *GetReply) error {
	n := c.node
	n.mu.Lock()
	content, ok := n.Files[args.Name]
	n.mu.Unlock()
	reply.Found, reply.Content = ok, content
	return nil
}

// handOffFiles sends every file whose key is no longer in (pred, self] to pred,
// deleting our copy only after the Store succeeded.
func (n *Node) handOffFiles(pred NodeRef) {
	n.mu.Lock()
	self := n.SelfRef
	toMove := make(map[string]string)
	for name, content := range n.Files {
		if !between(hashString(name), pred.ID, self.ID, true) {
			toMove[name] = content
		}
	}
	n.mu.Unlock()

	for name, content := range toMove {
		if err := call(pred.Address, "Store", &StoreArgs{Name: name, Content: content}, &Empty{}); err != nil {
			continue // keep our copy; we'll retry on the next accepted notify
		}
		n.mu.Lock()
		delete(n.Files, name)
		n.mu.Unlock()
	}
}


const rpcTimeout = 2 * time.Second

// ChordRPC is the type registered with net/rpc. Its exported methods
// (above) are what other nodes can call on us.
type ChordRPC struct {
	node *Node
}

// serve accepts connections forever; run it in its own goroutine.
func (n *Node) serve(listener net.Listener) {
	server := rpc.NewServer()
	if err := server.RegisterName("Chord", &ChordRPC{node: n}); err != nil {
		log.Fatalf("rpc register: %v", err)
	}
	for {
		conn, err := listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return // listener shut down
			}
			log.Printf("accept: %v", err)
			continue
		}
		go server.ServeConn(conn)
	}
}

// call invokes Chord.<method> on the node at address, with a timeout so a
// dead node shows up as an error instead of hanging forever.
func call(address string, method string, args interface{}, reply interface{}) error {
	conn, err := net.DialTimeout("tcp", address, rpcTimeout)
	if err != nil {
		return err
	}
	conn.SetDeadline(time.Now().Add(rpcTimeout))
	client := rpc.NewClient(conn)
	defer client.Close()
	return client.Call("Chord."+method, args, reply)
}
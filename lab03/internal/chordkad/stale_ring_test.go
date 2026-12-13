package chordkad

import (
	"net"
	"net/rpc"
	"strconv"
	"testing"
)

// startJoinedNode starts a node with the given ID on a free local port and
// joins it to the ring through via. Its periodic tasks have long intervals,
// so the ring stays in whatever state the test leaves it.
func startJoinedNode(t *testing.T, id int64, via string) *Node {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	node := newJoinTestNode("127.0.0.1", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port), id)
	server := rpc.NewServer()
	if err := RegisterRPC(server, node); err != nil {
		t.Fatal(err)
	}
	go server.Accept(listener)
	cleanup, err := node.Join(NodeRef{AddressAndPort: via})
	if err != nil {
		listener.Close()
		t.Fatalf("join of node %d: %v", id, err)
	}
	t.Cleanup(func() {
		cleanup()
		listener.Close()
	})
	return node
}

// TestJoinWhileRingIsSettling reproduces a join that used to fail with
// "linear phase did not reach the owner in 100 steps" when nodes are started
// about one stabilize interval apart. The state, right after a second node
// B joined the ring of A and its first stabilize ran:
//
//	A: predecessor B, successor list [A]   (A's own stabilize has not run yet)
//	B: successor A
//
// For a key in (A, B], A's neighbourhood names A itself as the owner (key in
// (A, successor A]) but its predecessor says otherwise, and the linear phase
// kept "moving" from A to A. As Chord's find_successor would, A must be
// taken as the owner: stabilize fixes the ring right after.
func TestJoinWhileRingIsSettling(t *testing.T) {
	a := startRingOfOne(t, 10)
	b := startJoinedNode(t, 50, a)
	if err := b.Stabilize(); err != nil { // notifies A: A's predecessor becomes B
		t.Fatal(err)
	}
	c := startJoinedNode(t, 30, a) // 30 is in (A, B]: the lookup goes through A
	if got := c.State().Successors[0].ID.Int64(); got != 10 && got != 50 {
		t.Fatalf("C's successor is %d, want A (10, stale) or B (50)", got)
	}
}

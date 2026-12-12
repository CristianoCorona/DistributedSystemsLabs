package chordkad

import (
	"errors"
	"math/big"
	"net"
	"net/rpc"
	"strconv"
	"testing"

	"github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/chord"
)

// newJoinTestNode builds a node with small k/alpha and long intervals, so the
// periodic tasks do not run during the test.
func newJoinTestNode(address, port string, id int64) *Node {
	return NewNode(address, port, big.NewInt(id), 1000, 1000, 1000, 2, 4, 2, LookupOptions{})
}

// startRingOfOne creates a one-node ring with the given ID on a free local
// port and returns its address. Everything is stopped when the test ends.
func startRingOfOne(t *testing.T, id int64) string {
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
	cleanup, err := node.Create()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup()
		listener.Close()
	})
	return node.Self.AddressAndPort
}

func TestJoinRefusesDuplicateID(t *testing.T) {
	existing := startRingOfOne(t, 42)
	via := NodeRef{AddressAndPort: existing}

	// Same ID, different address: the ID is taken.
	dup := newJoinTestNode("127.0.0.1", "1", 42)
	if cleanup, err := dup.Join(via); !errors.Is(err, chord.ErrIDInUse) {
		if cleanup != nil {
			cleanup()
		}
		t.Fatalf("joining with a taken ID: got error %v, want ErrIDInUse", err)
	}

	// A free ID joins normally.
	other := newJoinTestNode("127.0.0.1", "2", 43)
	cleanup, err := other.Join(via)
	if err != nil {
		t.Fatalf("joining with a free ID: %v", err)
	}
	cleanup()
}

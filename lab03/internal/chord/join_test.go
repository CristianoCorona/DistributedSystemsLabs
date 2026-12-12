package chord

import (
	"errors"
	"math/big"
	"net"
	"net/rpc"
	"strconv"
	"testing"
)

// startRingOfOne creates a one-node ring with the given ID, listening on a
// free local port, and returns its address. Everything is stopped when the
// test ends.
func startRingOfOne(t *testing.T, id int64) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	node := NewNode("127.0.0.1", port, big.NewInt(id), 1000, 1000, 1000, 2)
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
	dup := NewNode("127.0.0.1", "1", big.NewInt(42), 1000, 1000, 1000, 2)
	if cleanup, err := dup.Join(via); !errors.Is(err, ErrIDInUse) {
		if cleanup != nil {
			cleanup()
		}
		t.Fatalf("joining with a taken ID: got error %v, want ErrIDInUse", err)
	}

	// A free ID joins normally.
	other := NewNode("127.0.0.1", "2", big.NewInt(43), 1000, 1000, 1000, 2)
	cleanup, err := other.Join(via)
	if err != nil {
		t.Fatalf("joining with a free ID: %v", err)
	}
	cleanup()
}

func TestJoinAcceptsSameAddressAndID(t *testing.T) {
	existing := startRingOfOne(t, 42)
	host, port, _ := net.SplitHostPort(existing)

	// The same address and ID is the same node coming back before the ring
	// forgot it: it must be allowed in.
	again := NewNode(host, port, big.NewInt(42), 1000, 1000, 1000, 2)
	cleanup, err := again.Join(NodeRef{AddressAndPort: existing})
	if err != nil {
		t.Fatalf("rejoining with the same address and ID: %v", err)
	}
	cleanup()
}

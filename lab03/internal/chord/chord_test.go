package chord

import (
	"math/big"
	"testing"
)

func TestInInterval(t *testing.T) {
	tests := []struct {
		name               string
		start, end, id     int64
		inclusiveEnd, want bool
	}{
		{"inside", 10, 20, 15, false, true},
		{"start is excluded", 10, 20, 10, true, false},
		{"end excluded", 10, 20, 20, false, false},
		{"end included", 10, 20, 20, true, true},
		{"outside", 10, 20, 25, true, false},
		{"wrapping, after start", 200, 10, 250, false, true},
		{"wrapping, before end", 200, 10, 5, false, true},
		{"wrapping, outside", 200, 10, 100, true, false},
		{"start == end is the whole ring", 7, 7, 3, false, true},
		{"start == end, id == start, exclusive", 7, 7, 7, false, false},
		{"start == end, id == start, inclusive", 7, 7, 7, true, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := InInterval(big.NewInt(tt.start), big.NewInt(tt.end), big.NewInt(tt.id), tt.inclusiveEnd)
			if got != tt.want {
				t.Errorf("InInterval(%d, %d, %d, %v) = %v, want %v",
					tt.start, tt.end, tt.id, tt.inclusiveEnd, got, tt.want)
			}
		})
	}
}

func ref(addr string, id int64) NodeRef {
	return NodeRef{AddressAndPort: addr, ID: big.NewInt(id)}
}

func TestClosestPrecedingNode(t *testing.T) {
	n := &Node{
		Self:        ref("self", 100),
		Successors:  []NodeRef{ref("s1", 110), ref("s2", 120)},
		FingerTable: make([]NodeRef, keySpaceNrBits+1),
	}

	// Empty finger table: the successor list is enough to make progress.
	if got := n.closestPrecedingNode(big.NewInt(130)); got.AddressAndPort != "s2" {
		t.Errorf("with only successors: got %s, want s2", got.AddressAndPort)
	}
	// Nothing precedes the key: fall back to the successor, never to self.
	if got := n.closestPrecedingNode(big.NewInt(105)); got.AddressAndPort != "s1" {
		t.Errorf("with no preceding node: got %s, want s1", got.AddressAndPort)
	}
	// A finger closer to the key wins over the successors.
	n.FingerTable[5] = ref("f5", 125)
	n.FingerTable[9] = ref("f9", 300)
	if got := n.closestPrecedingNode(big.NewInt(130)); got.AddressAndPort != "f5" {
		t.Errorf("with fingers: got %s, want f5", got.AddressAndPort)
	}
	// f9 (300) is past the key 200, so it must not be chosen.
	if got := n.closestPrecedingNode(big.NewInt(200)); got.AddressAndPort != "f5" {
		t.Errorf("finger past the key: got %s, want f5", got.AddressAndPort)
	}
}

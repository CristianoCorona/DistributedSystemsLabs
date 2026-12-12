package chordkad

import (
	"math/big"
	"testing"
)

func ref(id int64) NodeRef {
	return NodeRef{AddressAndPort: "n" + big.NewInt(id).String(), ID: big.NewInt(id)}
}

func TestBucketIndex(t *testing.T) {
	tests := []struct {
		self, other int64
		want        int
	}{
		{0b1000, 0b1001, 0},  // distance 1
		{0b1000, 0b1010, 1},  // distance 2
		{0b1000, 0b1011, 1},  // distance 3
		{0b1000, 0b0000, 3},  // distance 8
		{0b1000, 0b0111, 3},  // distance 15
		{0b1000, 0b1000, -1}, // ourselves
	}
	for _, tt := range tests {
		if got := bucketIndex(big.NewInt(tt.self), big.NewInt(tt.other)); got != tt.want {
			t.Errorf("bucketIndex(%b, %b) = %d, want %d", tt.self, tt.other, got, tt.want)
		}
	}
}

func TestRandomIDInBucket(t *testing.T) {
	self := big.NewInt(0b1011_0110)
	for i := 0; i < 8; i++ {
		for trial := 0; trial < 20; trial++ {
			if got := bucketIndex(self, randomIDInBucket(self, i)); got != i {
				t.Fatalf("randomIDInBucket(_, %d) landed in bucket %d", i, got)
			}
		}
	}
}

// newTestNode builds an unlocked node with the given ID and bucket size.
func newTestNode(id int64, k int) *Node {
	n := NewNode("n", "0", big.NewInt(id), 1, 1, 1, 4, k, 3, AllOptions)
	n.Successors = []NodeRef{n.Self}
	n.lock.Unlock()
	return n
}

func TestObserveLeastRecentlySeen(t *testing.T) {
	n := newTestNode(0, 2)
	// 4, 5, 6 all go to bucket 2 (distance in [4, 8)).
	if p := n.observeLocked(ref(4)); p != nil {
		t.Fatal("bucket not full, nothing to ping")
	}
	n.observeLocked(ref(5))
	// Seeing 4 again moves it to the tail: 5 is now the least recently seen.
	n.observeLocked(ref(4))
	if got := n.Buckets[2]; got[0].ID.Int64() != 5 || got[1].ID.Int64() != 4 {
		t.Fatalf("bucket = %v, want [5 4]", got)
	}
	// The bucket is full: 6 is not added, and the head (5) must be pinged.
	p := n.observeLocked(ref(6))
	if p == nil || p.ID.Int64() != 5 || len(n.Buckets[2]) != 2 {
		t.Fatalf("full bucket: toPing = %v, bucket = %v", p, n.Buckets[2])
	}
	// forget makes room.
	n.forget(ref(5))
	if got := n.Buckets[2]; len(got) != 1 || got[0].ID.Int64() != 4 {
		t.Fatalf("after forget, bucket = %v", got)
	}
}

func TestClosestLocked(t *testing.T) {
	n := newTestNode(0, 8)
	for _, id := range []int64{1, 2, 7, 12, 13} {
		n.observeLocked(ref(id))
	}
	got := n.closestLocked(big.NewInt(12), 3)
	want := []int64{12, 13, 7} // XOR distances 0, 1, 11
	for i := range want {
		if got[i].ID.Int64() != want[i] {
			t.Fatalf("closestLocked(12, 3) = %v, want %v", got, want)
		}
	}
}

func TestOwnerIndex(t *testing.T) {
	node, pred := ref(20), ref(10)
	succs := []NodeRef{ref(30), ref(40), ref(50)}
	tests := []struct {
		key       int64
		wholeList bool
		want      int
	}{
		{15, false, ownerIsNode},  // in (pred, node]
		{20, false, ownerIsNode},  // the node's own ID is its own key
		{25, false, 0},            // in (node, successor]
		{35, false, ownerUnknown}, // beyond the first successor
		{35, true, 1},             // ... but inside the list
		{55, true, ownerUnknown},  // beyond the whole list
		{5, true, ownerUnknown},   // before the predecessor
	}
	for _, tt := range tests {
		if got := ownerIndex(node, &pred, succs, big.NewInt(tt.key), tt.wholeList); got != tt.want {
			t.Errorf("key %d, wholeList %v: got %d, want %d", tt.key, tt.wholeList, got, tt.want)
		}
	}
}

func TestWalkFromList(t *testing.T) {
	succs := []NodeRef{ref(30), ref(40), ref(50)}
	w := walkFromList(ref(20), succs, 1)
	if w.node.ID.Int64() != 40 || w.below.ID.Int64() != 30 || len(w.pending) != 1 || w.pending[0].ID.Int64() != 50 {
		t.Fatalf("walkFromList(_, _, 1) = %+v", w)
	}
	if w := walkFromList(ref(20), succs, 0); w.below.ID.Int64() != 20 {
		t.Fatalf("the first successor is preceded by the node itself, got %v", w.below)
	}
}

func TestRingDistanceWraps(t *testing.T) {
	// From 2^160 - 1 to 1 is 2 steps clockwise.
	last := new(big.Int).Sub(ringSize, big.NewInt(1))
	if got := ringDistance(last, big.NewInt(1)); got.Int64() != 2 {
		t.Errorf("ringDistance(2^160-1, 1) = %v, want 2", got)
	}
	if got := ringDistance(big.NewInt(5), big.NewInt(3)); got.Cmp(new(big.Int).Sub(ringSize, big.NewInt(2))) != 0 {
		t.Errorf("ringDistance(5, 3) should be 2^160 - 2")
	}
}

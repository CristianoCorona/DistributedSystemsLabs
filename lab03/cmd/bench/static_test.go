package main

import (
	"math/rand"
	"sort"
	"testing"
)

// TestXORClosest checks the trie walk against a brute-force search.
func TestXORClosest(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for trial := 0; trial < 200; trial++ {
		n := 1 + rng.Intn(50)
		ids := make([]uint64, 0, n)
		seen := map[uint64]bool{}
		for len(ids) < n {
			id := rng.Uint64() >> uint(rng.Intn(60)) // also small IDs: long shared prefixes
			if !seen[id] {
				seen[id] = true
				ids = append(ids, id)
			}
		}
		sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
		key := rng.Uint64() >> uint(rng.Intn(60))
		best := 0
		for i := range ids {
			if ids[i]^key < ids[best]^key {
				best = i
			}
		}
		if got := xorClosest(ids, key); got != best {
			t.Fatalf("xorClosest = %d (%x), brute force = %d (%x), key %x", got, ids[got], best, ids[best], key)
		}
	}
}

func TestSignedRingGap(t *testing.T) {
	for _, tt := range []struct{ a, b, n, want int }{{0, 1, 8, 1}, {1, 0, 8, -1}, {7, 0, 8, 1}, {0, 7, 8, -1}, {0, 4, 8, 4}} {
		if got := signedRingGap(tt.a, tt.b, tt.n); got != tt.want {
			t.Errorf("signedRingGap(%d, %d, %d) = %d, want %d", tt.a, tt.b, tt.n, got, tt.want)
		}
	}
}

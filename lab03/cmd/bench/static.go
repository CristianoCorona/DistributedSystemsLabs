package main

// The static analysis of the linear phase: how many ring positions separate
// the XOR-closest node of a key from the key's owner (its successor)? It
// needs no network: the Kademlia phase, when it converges, returns the
// XOR-closest live node (with high probability), so the length of the plain
// linear phase is a property of the set of IDs alone. This lets us look at
// rings far larger than the ones we can run (up to 10^5 nodes).
//
// IDs are random 64-bit integers: the top 64 bits of SHA-1 IDs, which is
// enough to order and compare up to 10^5 nodes without ties.

import (
	"encoding/csv"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// xorClosest returns the index in sorted (ascending, distinct) of the ID
// closest to key in XOR distance. It walks the implicit binary trie of the
// sorted IDs from the top bit: at each bit, it keeps the half of the current
// range whose bit equals key's, if that half is not empty. This is exactly
// how XOR distance works: agreeing on a higher bit beats anything below.
func xorClosest(sorted []uint64, key uint64) int {
	lo, hi := 0, len(sorted) // current range [lo, hi): IDs sharing the prefix so far
	for bit := 63; bit >= 0 && hi-lo > 1; bit-- {
		// First index in [lo, hi) whose bit is 1 (IDs share the higher bits,
		// so within the range those with bit 0 come first).
		mid := lo + sort.Search(hi-lo, func(i int) bool { return sorted[lo+i]>>uint(bit)&1 == 1 })
		if key>>uint(bit)&1 == 0 {
			if mid > lo {
				hi = mid
			} else {
				lo = mid // no ID agrees on this bit: all are on the other side
			}
		} else {
			if mid < hi {
				lo = mid
			} else {
				hi = mid
			}
		}
	}
	return lo
}

// successorIndex returns the index of the owner of key: first ID >= key.
func successorIndex(sorted []uint64, key uint64) int {
	return sort.Search(len(sorted), func(i int) bool { return sorted[i] >= key }) % len(sorted)
}

func runStatic(cfg config) {
	rng := rand.New(rand.NewSource(cfg.seed))
	sizes := []int{8, 16, 32, 64, 128, 256, 1024, 4096, 16384, 100000}
	const rings, keysPerRing = 20, 2000

	out, err := os.Create(filepath.Join(cfg.outDir, "static.csv"))
	if err != nil {
		panic(err)
	}
	defer out.Close()
	w := csv.NewWriter(out)
	defer w.Flush()
	w.Write([]string{"n", "gap", "count"}) // histogram: how many keys had each |gap|

	var b strings.Builder
	b.WriteString("| N | mean | p50 | p95 | p99 | max | owner = XOR-closest | owner after XOR-closest (walk forward) | owner before XOR-closest (walk backward) |\n|---|---|---|---|---|---|---|---|---|\n")
	for _, n := range sizes {
		var gaps []int
		zero, forward, backward := 0, 0, 0
		for ring := 0; ring < rings; ring++ {
			ids := make([]uint64, 0, n)
			seen := map[uint64]bool{}
			for len(ids) < n {
				id := rng.Uint64()
				if !seen[id] {
					seen[id] = true
					ids = append(ids, id)
				}
			}
			sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
			for k := 0; k < keysPerRing; k++ {
				key := rng.Uint64()
				g := signedRingGap(xorClosest(ids, key), successorIndex(ids, key), n)
				if g == 0 {
					zero++
				} else if g > 0 {
					forward++
				} else {
					backward++
					g = -g
				}
				gaps = append(gaps, g)
			}
		}
		sort.Ints(gaps)
		hist := map[int]int{}
		total := 0
		for _, g := range gaps {
			hist[g]++
			total += g
		}
		keys := make([]int, 0, len(hist))
		for g := range hist {
			keys = append(keys, g)
		}
		sort.Ints(keys)
		for _, g := range keys {
			w.Write([]string{strconv.Itoa(n), strconv.Itoa(g), strconv.Itoa(hist[g])})
		}
		m := len(gaps)
		fmt.Fprintf(&b, "| %d | %.2f | %d | %d | %d | %d | %.1f%% | %.1f%% | %.1f%% |\n", n,
			float64(total)/float64(m), gaps[m/2], gaps[m*95/100], gaps[m*99/100], gaps[m-1],
			100*float64(zero)/float64(m), 100*float64(forward)/float64(m), 100*float64(backward)/float64(m))
	}
	fmt.Print(b.String())
	os.WriteFile(filepath.Join(cfg.outDir, "static.md"), []byte(b.String()), 0o644)
}

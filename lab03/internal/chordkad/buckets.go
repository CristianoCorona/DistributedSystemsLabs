package chordkad

// This file is the Kademlia routing table: 160 k-buckets indexed by XOR
// distance (Kademlia paper §2.2), and the operations on it.

import (
	"crypto/rand"
	"math/big"
	"sort"

	"github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/chord"
)

// xorDistance is the Kademlia metric: d(a, b) = a XOR b, read as an integer.
func xorDistance(a, b *big.Int) *big.Int {
	return new(big.Int).Xor(a, b)
}

// bucketIndex returns the bucket of other in self's table: i such that
// d(self, other) is in [2^i, 2^(i+1)), i.e. the position of the highest bit
// in which the two IDs differ. It returns -1 for other == self.
func bucketIndex(self, other *big.Int) int {
	return xorDistance(self, other).BitLen() - 1
}

// observeLocked records that we heard from contact (it sent us an RPC, or
// answered one), applying Kademlia's least-recently-seen policy:
//   - already in its bucket: move it to the tail (most recently seen);
//   - bucket not full: append it;
//   - bucket full: return the head (least recently seen), which the caller
//     must ping; contact replaces it only if it does not answer (see observe).
//     Old live nodes are preferred because they are likely to stay up.
//
// The caller must hold the lock.
func (n *Node) observeLocked(contact NodeRef) (toPing *NodeRef) {
	if contact.ID == nil || contact.AddressAndPort == n.Self.AddressAndPort {
		return nil
	}
	i := bucketIndex(n.Self.ID, contact.ID)
	if i < 0 {
		return nil
	}
	bucket := n.Buckets[i]
	for j, entry := range bucket {
		if entry.AddressAndPort == contact.AddressAndPort {
			// Move to the tail: shift the later entries one place left.
			copy(bucket[j:], bucket[j+1:])
			bucket[len(bucket)-1] = contact
			return nil
		}
	}
	if len(bucket) < n.k {
		n.Buckets[i] = append(bucket, contact)
		return nil
	}
	head := bucket[0]
	return &head
}

// observe is observeLocked for callers that do not hold the lock. If the
// bucket is full, the least recently seen node is pinged in a goroutine,
// without the lock, and evicted in favour of contact only if it is dead.
func (n *Node) observe(contact NodeRef) {
	n.lock.Lock()
	head := n.observeLocked(contact)
	if head == nil || n.pinging[head.AddressAndPort] {
		n.lock.Unlock()
		return
	}
	n.pinging[head.AddressAndPort] = true
	n.lock.Unlock()

	go func() {
		err := chord.Call(head.AddressAndPort, "Node.Ping", &PingArgs{Sender: &n.Self}, &PingReply{})
		n.lock.Lock()
		delete(n.pinging, head.AddressAndPort)
		n.lock.Unlock()
		if err != nil {
			n.forget(*head) // makes room for contact
			n.observe(contact)
		} else {
			n.observe(*head) // alive: it becomes the most recently seen
		}
	}()
}

// observeAll observes every node in contacts.
func (n *Node) observeAll(contacts []NodeRef) {
	for _, contact := range contacts {
		n.observe(contact)
	}
}

// forget removes a node that did not answer from its bucket. The successor
// list and the predecessor are left to Stabilize and CheckPredecessor, as in
// chord.
func (n *Node) forget(dead NodeRef) {
	if dead.ID == nil {
		return
	}
	n.lock.Lock()
	defer n.lock.Unlock()
	i := bucketIndex(n.Self.ID, dead.ID)
	if i < 0 {
		return
	}
	bucket := n.Buckets[i]
	for j, entry := range bucket {
		if entry.AddressAndPort == dead.AddressAndPort {
			n.Buckets[i] = append(bucket[:j:j], bucket[j+1:]...) // a new array: State copies may share the old one
			return
		}
	}
}

// closestLocked returns up to count known nodes sorted by XOR distance to
// target, nearest first: the answer to a FindClosest RPC (Kademlia's
// FIND_NODE). Known nodes are the buckets plus the successor list and the
// predecessor (normally in the buckets already, but they are the most
// up-to-date contacts we have). We are never in the result. The caller must
// hold the lock.
func (n *Node) closestLocked(target *big.Int, count int) []NodeRef {
	seen := map[string]bool{n.Self.AddressAndPort: true}
	var known []NodeRef
	add := func(ref NodeRef) {
		if ref.ID != nil && !seen[ref.AddressAndPort] {
			seen[ref.AddressAndPort] = true
			known = append(known, ref)
		}
	}
	for _, bucket := range n.Buckets {
		for _, ref := range bucket {
			add(ref)
		}
	}
	for _, ref := range n.Successors {
		add(ref)
	}
	if n.Predecessor != nil {
		add(*n.Predecessor)
	}
	sortByXOR(known, target)
	if len(known) > count {
		known = known[:count]
	}
	return known
}

// sortByXOR sorts refs by XOR distance to target, nearest first.
func sortByXOR(refs []NodeRef, target *big.Int) {
	sort.Slice(refs, func(a, b int) bool {
		return xorDistance(refs[a].ID, target).Cmp(xorDistance(refs[b].ID, target)) < 0
	})
}

// Refresh replaces fix_fingers and runs every --tff ms. Kademlia (§2.3)
// refreshes a bucket by looking up a random ID in its range; the lookup
// contacts nodes at that distance, and every node that answers is observed.
// Each call refreshes one bucket, going round from bucket 159 (the farthest
// half of the ring) downwards.
//
// Buckets far below the lowest non-empty one cover tiny XOR ranges around
// our ID that, with N nodes, are empty with high probability: refreshing
// them would only rediscover our closest nodes, which Stabilize already
// gives us. So the round only goes down to one below the lowest non-empty
// bucket, which costs about log2(N) refreshes per round instead of 160.
//
// To keep the comparison with Chord fair, a new round starts at most once
// every 160 calls, like a full round of fix_fingers: both tables are then
// refreshed completely every 160 * tff ms, and the remaining calls do
// nothing. (Kademlia itself refreshes a bucket only if no lookup touched it
// for an hour.)
func (n *Node) Refresh() error {
	n.lock.Lock()
	n.refreshTicks++
	lowest := keySpaceNrBits - 1
	for i := range n.Buckets {
		if len(n.Buckets[i]) > 0 {
			lowest = i
			break
		}
	}
	if n.refreshIndex <= lowest-1 || n.refreshIndex <= 0 {
		// The round is over: wait for the next one.
		if n.refreshTicks < keySpaceNrBits {
			n.lock.Unlock()
			return nil
		}
		n.refreshTicks = 0
		n.refreshIndex = keySpaceNrBits // decremented to 159 below
	}
	n.refreshIndex--
	index := n.refreshIndex
	target := randomIDInBucket(n.Self.ID, index)
	local := n.localReplyLocked(target)
	n.lock.Unlock()

	// Only the Kademlia phase: a refresh needs contacts, not an owner, and
	// stopping early would defeat its purpose.
	result, err := runLookup(n.Self, &local, nil, target, n.k, n.alpha, LookupOptions{}, false)
	n.observeAll(result.contacted)
	for _, dead := range result.dead {
		n.forget(dead)
	}
	return err
}

// randomIDInBucket returns a random ID at XOR distance [2^i, 2^(i+1)) from
// self: flip bit i of self and randomise the bits below it.
func randomIDInBucket(self *big.Int, i int) *big.Int {
	low := new(big.Int)
	if i > 0 {
		low, _ = rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), uint(i)))
	}
	distance := new(big.Int).SetBit(low, i, 1)
	return xorDistance(self, distance)
}

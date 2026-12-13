# Bonus 4: merging Chord and Kademlia

This branch adds a clone of our Chord node that keeps **Chord ownership** and
uses **Kademlia routing**, as the assignment suggests, and a small benchmark
that compares the number of hops per lookup.

| Path | What it is |
|---|---|
| `internal/chordkad/` | the merged protocol (the clone of `internal/chord`) |
| `cmd/chordkad_client/` | the client: same flags and commands as `chord_client`, plus `-k`, `--alpha`, `--improve` |
| `cmd/bench/` | the benchmark (`main.go`) and its chart (`plot.py`) |
| `bench-results/` | the results used below |

The only additions to `internal/chord` are for the benchmark: an optional
delay per RPC (`metrics.go`, 0 in a normal run) and `FindSuccessorCounted`,
which also returns the number of hops.

## Design

**What stays Chord.** IDs (SHA-1, 160 bits), ownership (a key belongs to its
successor on the ring), successor list, predecessor, `stabilize`, `notify`,
`check_predecessor`, the key handover and the file store: same code as in
`internal/chord`.

**What becomes Kademlia.**

1. **Routing table.** The finger table becomes 160 k-buckets: bucket *i*
   holds up to *k* nodes whose XOR distance from us is in [2^i, 2^(i+1)).
   Every RPC carries its sender, which is added with Kademlia's rule: if the
   bucket is full, ping the least recently seen node and replace it only if
   it is dead.
2. **Refresh instead of fix_fingers.** Periodically, a bucket is refreshed by
   a lookup for a random ID in its range (as in the Kademlia paper).
3. **FindClosest RPC** (Kademlia's FIND_NODE): returns the *k* known nodes
   closest to a target in XOR distance.
4. **Two-phase lookup.**
   - *Kademlia phase*: keep a list of candidates sorted by XOR distance from
     the key; each round asks the α closest ones not asked yet, in parallel;
     stop when the *k* closest have all answered.
   - *Linear phase*: the XOR-closest node is near the key on the ring, but
     not necessarily its owner. From it, walk along the ring (the shorter
     way round), asking each node for its neighbours, until a node says "the
     key is in (my predecessor, me]". That node is the owner.
5. **Join**: a lookup for our own ID. Its result is our successor (Chord's
   join), and its Kademlia phase fills our buckets and puts us in the
   buckets of the nodes it asks (Kademlia's join).

**Improvements** (on by default, `--improve=false` gives the naive version).
The one that matters is **piggyback**: every FindClosest reply also carries
the responder's predecessor and successors, so the lookup stops as soon as a
responder owns the key or names its owner, without waiting for the *k*
closest. Two smaller tweaks come with it: the linear phase starts from the
node nearest to the key on the ring (not just the XOR-closest), and it can
jump along the successor list.

## How to run

```sh
go build -o chordkad ./cmd/chordkad_client
./chordkad -a 127.0.0.1 -p 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
./chordkad -a 127.0.0.1 -p 4171 --ja 127.0.0.1 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
CLIENT=./cmd/chordkad_client python3 test.py   # the basic test, on the clone

go run ./cmd/bench                              # the study below (2–3 minutes)
python3 cmd/bench/plot.py bench-results        # the chart (needs matplotlib)
```

`Lookup` in the client prints how many Kademlia rounds and linear steps it
took. `demo/demo.sh` starts 8 nodes in tmux (see the README).

## The study: hops per lookup

The benchmark starts a ring of N nodes in one process (each with its own RPC
server on localhost, so every message still goes through TCP), waits until
the ring is stable, then runs 300 lookups for random keys from random nodes
and checks every answer against the true owner. It compares:

- **Chord**: finger table, iterative lookup;
- **naive hybrid**: the two-phase lookup described above;
- **hybrid with piggyback**: the default.

A **hop** is a round trip the lookup has to wait for. Chord: one per node
asked. Hybrid: one per Kademlia round (the α queries of a round go out in
parallel, so they cost one round trip) plus one per linear step. Every RPC
gets an artificial 20 ms delay, so the latency column shows the hops in
milliseconds. Settings: k = 8, α = 3, r = 4.

| N | Chord | Naive hybrid | Hybrid with piggyback |
|---|---|---|---|
| 8 | 1.19 hops, 25 ms | 5.00 hops, 105 ms | 1.05 hops, 22 ms |
| 16 | 1.65 hops, 34 ms | 4.51 hops, 94 ms | 1.40 hops, 29 ms |
| 32 | 2.22 hops, 46 ms | 4.94 hops, 104 ms | 1.62 hops, 34 ms |
| 64 | 2.62 hops, 54 ms | 4.96 hops, 106 ms | 1.89 hops, 40 ms |
| 128 | 3.21 hops, 66 ms | 5.26 hops, 121 ms | 2.13 hops, 49 ms |

![hops](bench-results/hops.png)

Every lookup returned the right owner. Full table, with the maximum hops and
the linear steps: [`bench-results/summary.md`](bench-results/summary.md).

- **Chord** grows like log N, as expected.
- **The naive hybrid is the slowest**: about 5 hops whatever N is. The
  Kademlia phase waits for the *k* = 8 closest nodes to answer (about 3
  rounds), then the linear phase adds about 2 more steps.
- **With piggyback the hybrid beats Chord**, and the gap grows with N
  (2.13 vs 3.21 hops at N = 128): most lookups stop as soon as one reply
  names the owner.

## Answers to the three questions

### 1. How large is the local search? Is it guaranteed to be small?

**Small on average, but not guaranteed.** In the naive hybrid the linear
phase takes 1.5–2 steps on average and at most 6 in our runs, and it does
not grow with N (see `summary.md`). With piggyback it is under 1 step on
average.

Why it is small: the XOR-closest node shares the longest prefix with the
key, so it is in the same small region of the ID space as the owner; with
random IDs that region holds only a few nodes.

Why it is not guaranteed: XOR distance and ring distance are not the same
thing. Example: key 1000…0, no node starting with "1" near it. The
XOR-closest node is then the *first* node starting with "0", while the owner
is after the *last* one, so the walk crosses that whole group of nodes. With
unlucky or chosen IDs (e.g. `-i`) that can be O(N) steps. Random SHA-1 IDs
make it unlikely, not impossible.

### 2. Is it a good idea to merge Chord and Kademlia this way?

**It is a trade-off, not a clear win.**

- In favour: parallel lookups (with piggyback, fewer hops than Chord);
  buckets fill for free from normal traffic and hold *k* nodes per distance,
  so one dead contact does not block a lookup; correctness stays Chord's,
  because ownership only depends on successors and predecessors.
- Against: two metrics (XOR for routing, ring for ownership), so every lookup
  pays the translation (the linear phase) and each node maintains both the
  ring and the buckets; Kademlia's stop rule ("the *k* closest have
  answered") does not fit, because we need one owner, not *k* nodes, and
  without piggyback the hybrid needs 2–4× the hops of Chord; the α parallel
  queries and the bucket pings cost more messages than Chord.

If we wanted Kademlia's advantages, pure Kademlia (XOR ownership, files on
the *k* closest nodes, which also gives replication) would be cleaner.

### 3. Simple improvements

1. **Piggyback** the ring neighbours on every FindClosest reply and stop as
   soon as the owner is known: the improvement measured above, from about 5
   hops to about 2.
2. **Start the linear phase from the node nearest to the key on the ring**
   among all the nodes heard of: it avoids the long walks of question 1.
3. **Jump along the successor list** in the linear phase: bounds a long walk
   to gap / r steps.
4. **Owner confirmation**: only a node that has just answered "I own it" is
   returned, so the answer is always alive.

## Limitations

All nodes run on one machine and the network delay is a constant 20 ms per
RPC, so the absolute latencies are indicative; the number of hops is the
robust metric. Rings up to 128 nodes.

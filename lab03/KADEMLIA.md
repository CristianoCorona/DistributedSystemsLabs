# Bonus 4: merging Chord and Kademlia

This branch adds a clone of our Chord node that keeps **Chord ownership** and
uses **Kademlia routing**, as suggested by the assignment, plus a benchmark
harness that compares it with the original.

| Path | What it is |
|---|---|
| `internal/chordkad/` | the merged protocol (the clone of `internal/chord`) |
| `cmd/chordkad_client/` | the client: same flags and commands as `chord_client`, plus `-k`, `--alpha`, `--improve` |
| `cmd/bench/` | the measurement harness (`main.go`), the static analysis (`static.go`) and the charts (`plot.py`) |
| `bench-results/` | the measurements used below (CSV, Markdown summaries, PNG charts) |

The only change to the original `internal/chord` is instrumentation for the
harness (`metrics.go`: RPC counters and an optional per-RPC delay;
`FindSuccessorCounted`, which also returns the number of hops). A normal run
is unaffected.

## Design

**What stays Chord.** IDs (SHA-1, 160 bits), successor list, predecessor,
`stabilize`, `notify`, `check_predecessor`, the key handover to a new
predecessor and the file store are the same code as in `internal/chord`. A
key is owned by its successor on the ring, so `StoreFile`/`Lookup` and the
handover behave exactly as before.

**What becomes Kademlia.**

1. *Routing table.* The 160-entry finger table becomes 160 k-buckets: bucket
   *i* holds up to *k* nodes at XOR distance in [2^i, 2^(i+1)), ordered from
   least to most recently seen. Every RPC a node receives carries the
   sender, which is inserted with Kademlia's LRU policy: if the bucket is full
   the least recently seen node is pinged and replaced only if it is dead.
   Successors, predecessor and every node that answers during a lookup are
   inserted too.
2. *Refresh instead of fix_fingers.* Every `--tff` ms one bucket is refreshed
   by a lookup for a random ID in its range (Kademlia §2.3). Buckets far
   below the lowest non-empty one are skipped (they are empty with high
   probability and stabilize already finds our closest nodes), and a round
   over the buckets starts at most once every 160 ticks: both protocols then
   refresh their whole table every 160 × `tff` ms, which keeps the traffic
   comparison fair.
3. *FindClosest RPC* (Kademlia's FIND_NODE): returns the *k* known nodes
   closest to a target in XOR distance, plus (piggybacked) the responder's
   predecessor and successor list.
4. *Two-phase lookup.*
   - **Kademlia phase**: a shortlist sorted by XOR distance to the key; each
     round sends FindClosest to the α closest nodes not yet queried, in
     parallel; it stops when the *k* closest nodes have all answered.
   - **Linear phase**: the XOR-closest node is near the key but is not
     necessarily its successor. From it, walk along the ring, asking each
     node for its neighbours (GetNeighbors), towards the key (whichever way
     round is shorter), until a node says "the key is in (my predecessor,
     me]". Only a node that has just answered is ever returned as the
     owner, so the answer is alive and agrees that it owns the key. Dead
     successors are skipped as in Chord.
5. *Join*: ping the bootstrap node (to learn its ID), then a lookup for our
   own ID: its result is our successor (Chord's join), and its Kademlia phase
   is Kademlia's join (it fills our buckets and puts us in the buckets of the
   nodes it queries).

**Improvements** (`LookupOptions`, all on by default, `--improve=false` for the
plain version):

- *Piggyback*: since every FindClosest reply carries the responder's ring
  neighbours, the lookup stops as soon as a responder owns the key, or names
  a successor that owns it (that node then confirms with one RPC).
- *BestStart*: start the linear phase from the node that most closely
  *precedes* the key on the ring among all nodes heard of, not from the
  XOR-closest; the walk is then forward and short.
- *SuccessorJumps*: in the linear phase look at the whole successor list and
  jump *r* nodes at a time instead of one.

## How to run

```sh
go build -o chordkad ./cmd/chordkad_client
./chordkad -a 127.0.0.1 -p 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
./chordkad -a 127.0.0.1 -p 4171 --ja 127.0.0.1 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
CLIENT=./cmd/chordkad_client python3 test.py   # the basic test, on the clone

go run ./cmd/bench -sizes 8,16,32,64,128 -out bench-results          # ~25 min
go run ./cmd/bench -sizes 64 -impls kad-plain,kad-pb,kad-bs,kad-sj,kad -kill "" -out bench-results/ablation
go run ./cmd/bench -static -out bench-results                         # < 1 s
python3 cmd/bench/plot.py bench-results                               # needs matplotlib
```

`Lookup` in the clone also prints the cost of the two phases, which is handy
in the demo.

## Method

The harness runs a whole ring of N nodes in one process. Each node has its
own RPC server on its own localhost port, so every message still goes
through TCP and `net/rpc` exactly as between separate clients. N nodes join
one at a time through a random member; the harness waits until every
successor and predecessor is correct, then 7 s more so that fingers and
buckets go through two full refresh rounds. Then, for each implementation
and N:

- **Lookups**: 500 lookups for random keys from random nodes, 8 at a time,
  with an artificial **20 ms delay per RPC** (on localhost an RPC takes
  microseconds, so without it latency would only measure CPU time). Every
  answer is checked against the true owner computed from the sorted IDs.
- **Maintenance traffic**: outgoing RPCs per node per second on the idle
  ring, by method.
- **Routing state**: distinct nodes in the finger table / buckets.
- **Failures**: on a fresh ring, kill 10% or 25% of the nodes at once, run
  200 lookups immediately (before the ring repairs), then again after 3 s.

Settings: k = 8, α = 3, r = 4, ts = 100 ms, tff = 20 ms, tcp = 200 ms.
"Sequential steps" are the round trips a lookup waits for one after the
other: Chord's hops, or the Kademlia rounds (whose α RPCs overlap) plus the
linear-phase RPCs.

The **static analysis** answers the first question for rings far larger than
we can run: when the Kademlia phase converges it returns the XOR-closest
node, so the length of the plain linear phase depends only on the set of IDs.
For random rings of 8 to 100,000 nodes (20 rings × 2,000 keys each) it
computes how many ring positions separate each key's XOR-closest node from
its owner.

## Results

Full tables: [`bench-results/summary.md`](bench-results/summary.md) (main
run), [`bench-results/ablation/summary.md`](bench-results/ablation/summary.md)
(one improvement at a time), [`bench-results/static.md`](bench-results/static.md)
(static analysis). Raw data: `lookups.csv`, `static.csv`. All lookups on
stable rings returned the correct owner (100% in every configuration).

### Lookup cost on a stable ring (20 ms per RPC)

| N | Chord: steps / RPCs / latency | Hybrid plain: steps / RPCs / latency | Hybrid improved: steps / RPCs / latency |
|---|---|---|---|
| 8 | 1.19 / 1.19 / 25 ms | 4.31 / 8.3 / 90 ms | 1.18 / 2.0 / 25 ms |
| 16 | 1.66 / 1.66 / 35 ms | 4.70 / 9.2 / 98 ms | 1.31 / 2.7 / 28 ms |
| 32 | 2.02 / 2.02 / 42 ms | 4.50 / 9.3 / 94 ms | 1.67 / 3.6 / 35 ms |
| 64 | 2.60 / 2.60 / 54 ms | 4.92 / 10.3 / 105 ms | 1.84 / 4.2 / 40 ms |
| 128 | 3.14 / 3.14 / 65 ms | 5.05 / 11.0 / 131 ms | 2.10 / 5.1 / 53 ms |

![steps](bench-results/steps.png)
![latency](bench-results/latency.png)

- **Plain hybrid is worse than Chord**: about 2× the latency and 3.5–7× the
  RPCs. The Kademlia phase only ends when the *k* = 8 closest nodes have all
  answered (about 3 rounds of α = 3 RPCs, whatever N is), and the linear
  phase adds 1.3–1.7 more sequential RPCs.
- **Improved hybrid beats Chord on latency** from N = 16 on (−19% to −26%
  latency at N = 64 and 128, and the gap in steps grows with N: 2.10 vs 3.14
  at N = 128; at N = 8 they are equal), but it sends 1.6–1.8× the RPCs (5.1
  vs 3.1 at N = 128): the α parallel queries buy latency with bandwidth.

### Which improvement matters (N = 64 and 128, `ablation/summary.md`)

| N = 128 | steps | RPCs | latency | linear RPCs mean / max |
|---|---|---|---|---|
| plain | 5.27 | 11.2 | 121 ms | 1.75 / 5 |
| + Piggyback only | 2.19 | 5.2 | 51 ms | 0.70 / 1 |
| + BestStart only | 5.02 | 11.0 | 112 ms | 1.50 / 5 |
| + SuccessorJumps only | 5.12 | 11.0 | 116 ms | 1.64 / 5 |
| all three | 2.14 | 5.2 | 50 ms | 0.62 / 1 |

Piggyback does almost all the work: it removes the Kademlia termination cost
(no need to wait for the *k* closest) and most of the linear phase. BestStart
shortens the linear phase a little; SuccessorJumps changes nothing, because
the linear phase is already shorter than a successor list.

(BestStart first chose "the closest node *before* the key"; the ablation
showed walks of up to 31 nodes, because the XOR-closest nodes can all lie
after the key. It now picks the nearest node on either side. The main run's
improved rows were measured before that change, but with Piggyback every
stable lookup stops early and BestStart is never reached; the ablation,
measured after the change, gives the same numbers: 1.85 vs 1.84 steps at
N = 64.)

### Resources

| N | Chord: table / maintenance RPC/node/s | Hybrid: table / maintenance RPC/node/s |
|---|---|---|
| 8 | 3.4 / 25.7 | 7.0 / 31.7 |
| 32 | 5.5 / 27.8 | 22.5 / 50.1 |
| 128 | 7.4 / 30.1 | 39.4 / 72.4 |

![resources](bench-results/resources.png)

Both protocols spend 25 RPC/node/s on the ring itself (stabilize + notify +
check_predecessor at our intervals). On top of that Chord's fix_fingers costs
1–5 RPC/node/s (most finger lookups are answered locally), while the hybrid
spends 7–24 on bucket refreshes (each is a full Kademlia lookup) and 5–29 on
pings, mostly the LRU check when a full bucket hears from a new node. The
hybrid knows 5× more nodes (k per bucket instead of one finger per
distance), which is what makes its lookups short, and costs 2.4× the
maintenance traffic at N = 128.

### Failures (kill 10% / 25% of the nodes at once)

![failures](bench-results/failures.png)

Right after the kills, Chord returns a dead node as owner in up to 20% of the
lookups (a finger or successor pointer that stabilize has not fixed yet: the
RPC succeeds, the answer is wrong). The hybrid never returns a node that has
not just confirmed ownership itself and skips dead successors, so the
improved version returns the live owner in 98–100% of the lookups right
after killing 25% of the nodes. The plain hybrid's errors are failed lookups
(an error, never a wrong owner); our guess is a backward walk that runs into
a dead predecessor before any live node below the key is known. After 3 s every configuration
is back to 100%, except one plain-hybrid ring at N = 128 with 32 kills (95%):
with r = 4, killing 25% of 128 nodes at once leaves 4 consecutive dead nodes
with probability ≈ 30% (simulated), which breaks the ring for both protocols:
that is the paper's limit on simultaneous failures, not a lookup problem.

## Answers to the three questions

### 1. How large is the local search? Is it guaranteed to be small?

**On average it is tiny and does not grow with N; it is not guaranteed.**

From the static analysis (random IDs, 40,000 keys per size):

| N | mean | p95 | p99 | max | owner = XOR-closest | owner after it | owner before it |
|---|---|---|---|---|---|---|---|
| 64 | 0.72 | 2 | 4 | 8 | 42% | 50% | 8% |
| 1,024 | 0.71 | 2 | 3 | 8 | 43% | 50% | 8% |
| 100,000 | 0.72 | 2 | 3 | 11 | 42% | 50% | 8% |

![linear phase](bench-results/linear_phase.png)

The measured rings agree: the XOR-closest node is 0.4–0.75 positions from
the owner on average, at most 5, and the plain linear phase costs 1.3–1.7
RPCs (including the owner's confirmation).

Why: let *p* be the longest prefix the key shares with any node. The
XOR-closest node *c* shares it too, so *c* and the owner are both in or right
next to the subtree of IDs with prefix *p*, and a random ID space puts O(1)
nodes in such a subtree on average. The tail falls off geometrically (each extra
position is roughly 3–7× less likely) and the maximum over 40,000 keys
grows very slowly (4 at N = 8, 11 at N = 100,000).

But nothing bounds it in the worst case. If the key is 1000…0 and the
subtree "1…" near it is empty, the XOR-closest node is the one in the "0…"
side whose low bits are smallest, i.e. the *first* node of that side, and
the owner is after the *last* one: the walk crosses every node of that
subtree, O(N) with unlucky or adversarial IDs (e.g. IDs chosen with `-i`, or
a cluster of nodes). Random SHA-1 IDs make this unlikely, not impossible.
BestStart avoids it in practice (the nearest node on the ring among the
shortlist is always close), and SuccessorJumps would bound a long walk to
gap / r steps.

### 2. Is it a good idea to merge Chord and Kademlia this way?

**As an experiment yes; as a design, only with the improvements, and even
then it is a trade-off rather than a clear win.**

Advantages:

- *Parallel, latency-oriented lookups*: with Piggyback the hybrid needs
  21–33% fewer sequential round trips than Chord for N ≥ 16, and the gap
  grows with N.
- *Routing state for free*: buckets fill from normal traffic (every request
  carries its sender) and hold *k* alternatives per distance, so a dead
  contact costs a parallel query, not a timeout on the only finger.
- *Correctness is still Chord's*: ownership and the linear phase rely only
  on successors and predecessors, so the consistency arguments of the Chord
  paper still hold, and the key handover is unchanged.

Problems:

- *Two metrics, two structures*: routing converges in XOR space, ownership
  is in ring order, so every lookup pays a translation (the linear phase)
  and the protocol must maintain both the ring and the buckets.
- *Kademlia's termination rule does not fit*: Kademlia looks for the *k*
  closest nodes (it stores a value on all of them), so it waits for all *k*
  to answer. We need one owner. The plain hybrid pays ~3 rounds for
  nothing: it is 2× slower than Chord.
- *More bandwidth and state*: 1.6–1.8× the RPCs per lookup with the
  improvements (3.5–7× without), 2.4× the maintenance traffic and 5× the
  routing entries at N = 128.
- *Unbounded worst case* for the linear phase (question 1).

If we wanted Kademlia's benefits, the cleaner options are to go fully
Kademlia (XOR ownership, values stored on the k closest nodes, which also
gives replication) or to keep Chord and add parallel lookups over several
fingers; the hybrid sits between the two and inherits costs from both.

### 3. Simple additions that improve the merged implementation

Implemented and measured (ablation above):

1. **Piggyback the ring neighbours on FindClosest replies** and stop the
   lookup as soon as a responder owns the key or names its owner: −58%
   latency, −54% RPCs at N = 128. The single most useful addition.
2. **Start the linear phase from the node nearest to the key on the ring**
   among all nodes heard of: shorter linear phase, and it removes the long
   walks of the worst case.
3. **Successor-list jumps** in the linear phase: no measurable gain here
   (the walk is already shorter than r), but it bounds a long walk.
4. **Owner confirmation + skipping dead successors** (a robustness
   addition): the answer is always a live node that agrees it owns the key,
   98–100% correct right after mass failures, versus 80–97% for Chord.

Not implemented, cheap to try: a smaller α or *k* for owner lookups (fewer
RPCs; the shortlist only needs to get near the key), refreshing only buckets
not used by recent lookups (Kademlia's rule, cuts the refresh traffic on a
busy node), and caching recently found owners.

## Limitations of the measurements

- All nodes run on one 4-core machine and the network delay is simulated
  (a constant 20 ms per RPC), so absolute latencies are indicative; the
  number of sequential round trips is the robust metric.
- Rings up to 128 nodes on the network side; larger sizes only in the
  static analysis of the linear phase.
- Maintenance traffic depends on the intervals (ts = 100 ms, tff = 20 ms,
  tcp = 200 ms here); the comparison is fair because both protocols refresh
  their whole table once every 160 × tff.

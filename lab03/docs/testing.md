# Testing (branch `Lab03-kademlia`)

This branch has the same Chord code as the base before bonuses 3 and 5, plus the hybrid
clone (`internal/chordkad`, `cmd/chordkad_client`) and the benchmark harness (`cmd/bench`).
The tests of the base Chord are described on branch `Lab03-aron`, in `lab03/docs/testing.md`;
this file covers what is specific to bonus 4. The design and the results are in
[KADEMLIA.md](../KADEMLIA.md).

## Four layers

| Layer | Where | What it covers | Time |
|---|---|---|---|
| Unit tests | `internal/chordkad/*_test.go` | k-buckets (index, LRU policy, closest nodes), the linear phase helpers, ring distance, the duplicate-ID check of `Join` and a join on a ring still settling, over real RPCs | ~1 s |
| Unit tests | `cmd/bench/static_test.go` | the two helpers of the static analysis | ~1 s |
| End-to-end | `test.py` with `CLIENT=./cmd/chordkad_client` | 8 real hybrid processes: `StoreFile` and `Lookup` from another node | ~10 s |
| Benchmark as oracle | `go run ./cmd/bench` | every lookup of the measurements is checked against the true owner | minutes |

From `lab03/`:

```sh
go vet ./...
go test -race ./...
CLIENT=./cmd/chordkad_client python3 test.py   # the hybrid client
python3 test.py                                # plain Chord
```

```
ok  	github.com/CristianoCorona/DistributedSystemsLabs/lab03/cmd/bench	1.021s
?   	github.com/CristianoCorona/DistributedSystemsLabs/lab03/cmd/chord_client	[no test files]
?   	github.com/CristianoCorona/DistributedSystemsLabs/lab03/cmd/chordkad_client	[no test files]
ok  	github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/chord	1.024s
ok  	github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/chordkad	1.025s
ok  	github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/filestore	1.014s
```

## Properties covered by the unit tests

| Property | Tests |
|---|---|
| A node goes in bucket *i* when its XOR distance is in [2^i, 2^(i+1)); ourselves in none | `TestBucketIndex` |
| A random ID drawn for refreshing bucket *i* falls in bucket *i* | `TestRandomIDInBucket` |
| A node seen again moves to the tail; a full bucket does not take a new node and names its least recently seen node to ping; `forget` makes room | `TestObserveLeastRecentlySeen` |
| The *k* closest known nodes are sorted by XOR distance to the target | `TestClosestLocked` |
| The owner of a key, from a node's predecessor and successor list: the node itself, its first successor, a later successor (only when the whole list is used), or unknown | `TestOwnerIndex` |
| The linear phase can start from any entry of a successor list, with the right "previous" node | `TestWalkFromList` |
| The clockwise ring distance wraps past 2^160 | `TestRingDistanceWraps` |
| `Join` with an ID already used by another address fails with `ErrIDInUse`; a free ID joins | `TestJoinRefusesDuplicateID` (chordkad) |
| A join while the ring is still settling (a node whose successor list still points to itself but already has a predecessor) succeeds instead of looping in the linear phase | `TestJoinWhileRingIsSettling` |
| The trie walk of the static analysis finds the XOR-closest ID, checked against brute force on 200 random sets | `TestXORClosest` |
| The signed distance between two ring positions takes the shorter way round | `TestSignedRingGap` |

The `internal/chord` tests are the base ones (`TestInInterval`, `TestClosestPrecedingNode`,
the two join tests); `internal/filestore` has only `TestValidName` and `TestStoreGetRemove`,
since replicas are not on this branch.

**What is not unit-tested, and why.** The Kademlia phase (α parallel `FindClosest`, the
shortlist) and the improvements need a whole ring: the benchmark exercises them on rings of
8 to 128 nodes and checks every answer (below).

## `test.py` with both clients

`test.py` reads `CLIENT` (default `./cmd/chord_client`) and builds that client as `./chord`;
the hybrid client takes the same flags and commands. Steps 1 to 4 (8 nodes, `StoreFile`,
`Lookup` from another node) pass with both clients. The last step (the file survives the
death of its owner) **fails on this branch with both clients, by design**: this branch starts
before bonus 3, so there are no replicas. The script stops with:

```
Error looking up file: calling FileStore.GetFile on 127.0.0.1:5171: file does not exist
AssertionError: FAIL: File lost after primary owner crashed!
```

With the hybrid client, `Lookup` also prints the cost of its two phases, for example
`Owner found after 1 Kademlia rounds (3 FindClosest RPCs) and 1 linear steps (early stop: true)`
(from a `test.py` run).

## The benchmark as a correctness check

The harness (`cmd/bench`, method in [KADEMLIA.md](../KADEMLIA.md#method)) computes the true
owner of every key from the sorted list of live node IDs and compares it with the answer of
each lookup (`correct` column of `bench-results/lookups.csv`).

- **Stable rings.** 500 lookups per implementation and size (N = 8 to 128): 100% correct in
  every configuration, for Chord, the plain hybrid and the hybrid with the improvements
  ([summary.md](../bench-results/summary.md)).
- **Right after failures.** 10% or 25% of the nodes killed at once, 200 lookups before any
  repair, 200 more after 3 s. After 3 s every implementation is back to 100%. Right after the
  kill, Chord answers 80 to 97.5% correctly (the owner's predecessor still points to the dead
  node) and the improved hybrid 98 to 100%, because its linear phase returns only a node that
  has just answered.

## Reproducing the measurements

```sh
go run ./cmd/bench -sizes 8,16,32,64,128 -out bench-results      # main run, about 25 min
go run ./cmd/bench -sizes 64 -impls kad-plain,kad-pb,kad-bs,kad-sj,kad -kill "" -out bench-results/ablation
go run ./cmd/bench -static -out bench-results                     # linear phase, under 1 s
python3 cmd/bench/plot.py bench-results                           # charts, needs matplotlib
```

The committed results in [bench-results/](../bench-results/) were produced with these
commands. The latencies depend on the machine (all nodes run on one machine, with a
simulated 20 ms per RPC); the numbers of sequential steps and RPCs do not. Limits of the
measurements: [KADEMLIA.md](../KADEMLIA.md#limitations-of-the-measurements).

# Testing (branch `Lab03-kademlia`)

This branch has the same Chord code as the base before bonuses 3 and 5, plus the hybrid
clone (`internal/chordkad`, `cmd/chordkad_client`) and the benchmark (`cmd/bench`).
The tests of the base Chord are described on branch `Lab03-aron`, in `lab03/docs/testing.md`;
this file covers what is specific to bonus 4. The design and the results are in
[KADEMLIA.md](../KADEMLIA.md).

## Three layers

| Layer | Where | What it covers | Time |
|---|---|---|---|
| Unit tests | `internal/chordkad/*_test.go` | k-buckets (index, LRU policy, closest nodes), the linear phase helpers, ring distance, the duplicate-ID check of `Join` and a join on a ring still settling, over real RPCs | ~1 s |
| End-to-end | `test.py` with `CLIENT=./cmd/chordkad_client` | 8 real hybrid processes: `StoreFile` and `Lookup` from another node | ~10 s |
| Benchmark as oracle | `go run ./cmd/bench` | every lookup of the study is checked against the true owner | 2–3 min |

From `lab03/`:

```sh
go vet ./...
go test -race ./...
CLIENT=./cmd/chordkad_client python3 test.py   # the hybrid client
python3 test.py                                # plain Chord
```

```
?   	github.com/CristianoCorona/DistributedSystemsLabs/lab03/cmd/bench	[no test files]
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

The benchmark (`cmd/bench`, described in [KADEMLIA.md](../KADEMLIA.md#the-study-hops-per-lookup))
computes the true owner of every key from the sorted list of node IDs and compares it with
the answer of each lookup. 300 lookups per implementation and ring size (N = 8 to 128): 100%
correct for Chord, the naive hybrid and the hybrid with piggyback
([summary.md](../bench-results/summary.md), `correct` column).

```sh
go run ./cmd/bench                          # 2–3 minutes
python3 cmd/bench/plot.py bench-results     # the chart, needs matplotlib
```

The latencies depend on the machine (all nodes run on one machine, with a simulated 20 ms per
RPC); the numbers of hops do not.

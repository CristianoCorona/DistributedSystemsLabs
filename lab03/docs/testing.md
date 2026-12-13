# Testing

What each test does is written in its own comment; this file explains the strategy, which
properties are covered, how we know the tests are meaningful, and the manual scenarios for
the demo.

## Three layers

| Layer | Where | What it covers | Time |
|---|---|---|---|
| Unit tests | `internal/chord/*_test.go` | ring intervals, the choice of the next hop, the duplicate-ID check of `Join` over real RPCs | ~1 s |
| Unit tests | `internal/filestore/filestore_test.go` | file names, roles (primary, replica), promotion, demotion, replication and handover over real RPCs | ~1 s |
| End-to-end | `test.py` | 8 real `chord` processes on localhost: `StoreFile`, `Lookup` from another node, then the owner is killed and the file must still be found (bonus 3) | ~10 s |
| Manual | [below](#manual-scenarios), [cloud.md](cloud.md#demo-scenes) | what the examiners will ask: nodes started, killed and restarted one by one, locally or on AWS | |

From `lab03/`:

```sh
go vet ./...
go test -race ./...
python3 test.py
```

```
?   	github.com/CristianoCorona/DistributedSystemsLabs/lab03/cmd/chord_client	[no test files]
ok  	github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/chord	1.020s
ok  	github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/filestore	1.034s
```

Add `-v` to see each test by name. The unit tests use only `testing`, temporary directories
(`t.TempDir()`) and RPC servers on free `127.0.0.1` ports, so they need no running node and
leave nothing behind.

**What is not unit-tested, and why.** The periodic tasks (`Stabilize`, `FixFingers`,
`CheckPredecessor`), the iterative lookup across several nodes and the client's command loop
depend on several nodes and on timing: `test.py` and the manual scenarios cover them with
real processes.

## Properties covered by the unit tests

| Property | Tests |
|---|---|
| `InInterval` is right inside, at both ends (start excluded, end excluded or included), outside, across 0, and when `start == end` (ring of one node: the whole ring) | `TestInInterval` |
| With empty fingers, the successor list alone lets the lookup progress | `TestClosestPrecedingNode` |
| When nothing precedes the key, the next hop is the successor, never the node itself | `TestClosestPrecedingNode` |
| The closest preceding candidate wins; a finger past the key is never chosen | `TestClosestPrecedingNode` |
| `Join` with an ID already used by another address fails with `ErrIDInUse`; a free ID joins | `TestJoinRefusesDuplicateID` |
| The same address and ID (a restarted node) is allowed back in | `TestJoinAcceptsSameAddressAndID` |
| Only plain names are valid: no `/`, `..`, `.`, empty | `TestValidName` |
| A stored file reads back unchanged; a removed one is gone; a path is refused | `TestStoreGetRemove` |
| A replica never overwrites a primary | `TestReplicaNeverOverwritesPrimary` |
| A primary store over a replica makes it primary (handover, or a client's `StoreFile`) | `TestStoreFilePromotesReplica` |
| `PromoteReplicas` promotes only the replicas whose key is ours | `TestPromoteReplicas` |
| A handover does not demote a newer version stored meanwhile; with the current hash it does | `TestDemoteKeepsNewerPrimary` |
| `StoreFile` replicates synchronously to every target and reports how many confirmed | `TestReplicationAndHandover` |
| `SyncReplicas` sends a file that missed replication, and nothing on the next round | `TestReplicationAndHandover` |
| A handover makes the new owner primary and keeps a replica on the old one | `TestReplicationAndHandover` |

## Mutation check

To check that the unit tests tell correct code from incorrect code, one bug at a time was
introduced in `chord.go`, `filestore.go` or `filestore/rpc.go` and `go test ./internal/...`
was run (2026-12-13, commit `b9c018e`).

| Mutant | Caught by |
|---|---|
| inclusive end ignored in `InInterval` | `TestInInterval` |
| `&&` instead of `\|\|` in the wrapping case of `InInterval` | `TestInInterval`, `TestJoinRefusesDuplicateID` |
| `closestPrecedingNode` returns the node itself when nothing precedes the key | `TestClosestPrecedingNode` |
| successor list not searched in `closestPrecedingNode` | `TestClosestPrecedingNode` |
| first preceding candidate wins instead of the closest | `TestClosestPrecedingNode` |
| no duplicate-ID check in `Join` | `TestJoinRefusesDuplicateID` |
| the same address and ID also refused | `TestJoinAcceptsSameAddressAndID` |
| no plain-name check | `TestValidName`, `TestStoreGetRemove` |
| a replica overwrites a primary | `TestReplicaNeverOverwritesPrimary` |
| a replica stored as primary | `TestStoreFilePromotesReplica`, `TestPromoteReplicas`, `TestReplicationAndHandover` |
| `demote` ignores the hash | `TestDemoteKeepsNewerPrimary` |
| handover deletes the file instead of demoting it | `TestReplicationAndHandover` |
| no synchronous replication in `StoreFile` | `TestReplicationAndHandover` |
| `SyncReplicas` resends every file at every round | `TestReplicationAndHandover` |
| `SyncReplicas` ignores the hash (a changed file is never re-sent) | **survives** |
| `PromoteReplicas` also "promotes" primaries | survives (equivalent: only the count in the log changes) |

The first survivor is a real gap: no test stores a second version of a file on the owner and
checks that the successors get it. It is the case of a `StoreFile` that replaces a file
while a successor is unreachable.

## `test.py`

The script from the lab group, run from `lab03/` with `python3 test.py`. It builds `./chord`,
then:

1. starts 8 nodes on `127.0.0.1:5170` to `5177`, with `--ts 200 --tff 100 --tcp 200 -r 4`.
   The IDs are given with `-i` and evenly spaced (node *i* has ID `2i·16^39 + 1`), so the
   ownership is the same in every run; nodes 1 to 7 join through node 0, 0.2 s apart;
2. waits 3 s for the ring to stabilize;
3. `StoreFile lab3_sample_payload.txt` on node 1, `Lookup` of it on node 6: the content must be
   printed. The owner is node 0 (ID `1`), because the file's key is after node 7's ID;
4. kills the owner (found by its port in the `Lookup` output) with `SIGKILL`, waits 2.5 s,
   and looks the file up again from the node two places after it: the content must still be
   printed, now from the owner's successor (bonus 3).

Expected end of the output:

```
  PASS: Basic StoreFile & Lookup succeeded.
[5/5] Testing Fault Tolerance (Bonus Section 3): Killing owner candidates...
  Killing primary owner Node 0 (port 5170)...
  Post-crash Lookup output from Node 2:
  ...
> File content (stored on node 127.0.0.1:5171 (2000000000000000000000000000000000000001)):
Distributed hash tables are resilient!
  ...
  PASS: Fault-tolerant replication preserved file after node crash!
```

A failed check stops the script with an `AssertionError` naming it. The script leaves
`./chord`, `chord_client.log` and `filestore/` behind; all three are in `.gitignore`.

Limits of the script: it waits fixed times instead of polling, so a very slow machine could
fail it; it checks one file and one crash; and it does not check `PrintState`.

## Manual scenarios

These are the checks the examiners will ask for (8 nodes on screen, start, kill, restart).
They were last run on 2026-12-13 on localhost; the outputs below are from that run.

### Eight local nodes in tmux

From `lab03/`, after `go build -o chord ./cmd/chord_client`:

```sh
tmux new-session -d -s chord
for i in $(seq 1 7); do tmux split-window -t chord; tmux select-layout -t chord tiled; done
for i in $(seq 0 7); do
  join=""; [ "$i" -gt 0 ] && join="--ja 127.0.0.1 --jp 4170"
  tmux send-keys -t "chord:0.$i" "./chord -a 127.0.0.1 -p $((4170 + i)) $join --ts 1000 --tff 300 --tcp 1000 -r 4" Enter
  sleep 1
done
tmux attach -t chord
```

Node 0 (port 4170) creates the ring, the others join through it. To kill a node: Ctrl+C in
its pane (the other nodes see the same as a crash). To restart it: Up and Enter. To restart
node 0 itself, join through another node: `... -p 4170 --ja 127.0.0.1 --jp 4171 ...`.
On AWS, `cloud/demo.sh` does the same over four instances: [cloud.md](cloud.md).

### Scenarios

| Scenario | What to do | Expected |
|---|---|---|
| Ring forms | `PrintState` in a few panes, after a few seconds | successors in ID order, a predecessor, fingers filling in (`nil` until a full round, `160 × tff` = 48 s) |
| Store and look up | `StoreFile <file>` on one node, `Lookup <name>` on another | `File stored successfully on node <owner> (replicated on 4 successors)`, then the content with the owner's address and ID |
| Replicas on disk | `PrintState` on the owner and its successors, or `ls filestore/*/` | `(primary)` on the owner, `(replica)` on the next `r` nodes |
| File not stored | `Lookup nothere.txt` | `Error looking up file: ... file does not exist` |
| Kill the owner | Ctrl+C on the owner, then `Lookup` elsewhere | right after the kill it can still fail with `connection refused` (see [Known limits](design.md#known-limits)); after one stabilize interval, the content comes from the successor (with `served from a replica` if it has not promoted its copy yet) |
| Restart the owner | Up and Enter in its pane | it joins again and gets the file back as primary (`PrintState`: `dht.txt (primary)`); its successor keeps a replica |
| Kill two neighbours | Ctrl+C on the owner and its successor | the file is found on the next node (up to `r` consecutive nodes can die) |
| Duplicate ID | start a node with `-i` equal to a running node's ID | `Join failed: node ID already in use by <address> (ID <id>)`, exit status 1 |
| Wrong join address | `--jp` of a port where nothing listens | `Join failed: joining via ...: connection refused`, exit status 1 |
| Invalid flag | `--ts 0`, `-r 33`, `-i xyz`, `--ja` without `--jp` | the rule is printed (`-ts <interval> must be in the range [1, 60000]`), exit status 1 |
| Odd input | an empty line, `foo` | nothing, `Unknown command. Type 'Help' for a list of commands.` |

Run on 2026-12-13 (8 nodes, `--ts 200 --tcp 200 -r 3`): the owner was killed, a `Lookup` 0.3 s
later failed with `connection refused`, the one 2.5 s later was served by the successor; after
the restart, the restarted node held the file as primary again. In a second run the owner and
its successor were killed together: `Lookup` from a third node was served by the next node
already 0.3 s later.

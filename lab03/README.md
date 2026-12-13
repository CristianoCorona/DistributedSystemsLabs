# Lab 3 — Chord

A distributed file store in Go built on the Chord protocol. Every node is a `chord_client`
process: it joins the ring, keeps its successor list, predecessor and finger table up to date
in the background, and stores the files whose key falls between its predecessor and itself.
Nodes talk over Go `net/rpc` on TCP. The advanced parts on this branch are robust storage
(bonus 3) and the deployment on AWS with Docker (bonus 5); bonus 4, Chord merged with
Kademlia, lives on its own branch (see [below](#bonus-4-chord--kademlia)).

Our code lives in `internal/chord/` (the protocol and its RPCs), `internal/filestore/` (the
files a node stores, with their primary or replica role) and `cmd/chord_client/` (the
command line client).

Assignment text: [`docs/assignment.md`](docs/assignment.md).
Design decisions and their rationale: [`docs/design.md`](docs/design.md).
Tests, mutation check and manual scenarios: [`docs/testing.md`](docs/testing.md).

## Build and run

All commands run from `lab03`.

```sh
go build -o chord ./cmd/chord_client
./chord -a 127.0.0.1 -p 4170 --ts 1000 --tff 300 --tcp 1000 -r 4                         # new ring
./chord -a 127.0.0.1 -p 4171 --ja 127.0.0.1 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4  # join it
```

| Flag | Meaning |
|---|---|
| `-a`, `-p` | address and port the other nodes use to reach this node |
| `--ja`, `--jp` | a node of the ring to join (omit both to create a new ring) |
| `--ts`, `--tff`, `--tcp` | ms between stabilize, fix_fingers and check_predecessor runs |
| `-r` | length of the successor list, which is also the number of replicas |
| `-i` | optional node ID, in hex (at most 40 digits); by default the SHA-1 of `address:port` |
| `-b` | address to listen on, if different from `-a` (`0.0.0.0` in a container) |
| `--rt` | RPC timeout in ms (default 500) |

Commands at the prompt: `Lookup <file>` (`lu`), `StoreFile <path>` (`sf`), `PrintState` (`ps`),
`Help` (`h`), `Quit` (`q`). Each node keeps its files in `filestore/<ip>_<port>/`.

## Robust storage (bonus 3)

`StoreFile` saves the file on its owner as the **primary** copy and, in parallel, sends a
**replica** to each node of the owner's successor list. Every `ts` the owner compares its
primary files with what each successor holds and sends only the missing or changed ones.
When the owner dies, its successor gets a new predecessor and promotes the replicas it now owns
to primary copies; when a new node joins in front of the owner, the owner hands those files
over and keeps them as replicas. A file survives as long as one of the `r + 1` nodes holding
it is alive.

## Cloud (bonus 5)

The nodes run in Docker containers on several EC2 instances, two per instance, and talk over
private IPs. The scripts are in [`cloud/`](cloud/); setup, the demo and troubleshooting are
in [`docs/cloud.md`](docs/cloud.md). `docker-compose.yml` starts a small ring on one machine.

## Tests

```sh
go vet ./...
go test -race ./...     # unit tests: intervals, fingers, file names, replica roles, replication
python3 test.py         # 8-node ring: StoreFile and Lookup, then kill the owner and look up again
```

What each test covers, the mutation check and the manual scenarios for the demo (8 nodes in
tmux, kill and restart): [`docs/testing.md`](docs/testing.md).

## Requirements

| Requirement | Status | Verified by |
|---|---|---|
| Flags `-a -p --ja --jp --ts --tff --tcp -r -i` with the ranges of the assignment | done | manual scenarios (invalid flags exit with status 1) |
| ID = SHA-1 of `<ip>:<port>`, or `-i` | done | `test.py` (fixed `-i`), `PrintState` |
| `create`: successor list and fingers point to the node itself | done | `PrintState` on a ring of one |
| `join` as in §IV.E.1; a taken ID is refused | done | unit tests, `test.py` |
| `stabilize`, `fix_fingers`, `check_predecessor` in their own goroutines, every `--ts`, `--tff`, `--tcp` ms | done | manual scenarios, `test.py` |
| Successor list of `r` entries, dead successors skipped | done | `test.py` crash step, manual scenarios |
| Iterative lookup; dead hops routed around | done | unit tests (next hop), `test.py`, manual scenarios |
| `Lookup` prints the owner's ID, address, port and the file content | done | `test.py` |
| `StoreFile` stores a local file on the owner of its name's key | done | `test.py` |
| `PrintState`: own node and files, successors, fingers (equal entries as ranges) | done | manual scenarios |
| Ring kept correct under joins and failures; stored files found unless the owner dies | done | `test.py`, manual scenarios |
| Bonus 3: a file stays accessible while the ring is connected, despite failures | done (`r` + 1 copies on consecutive nodes) | unit tests, `test.py` crash step, manual scenarios (owner, and owner + successor, killed) |
| Bonus 4: Chord + Kademlia, with measurements | done, on branch `Lab03-kademlia` | see that branch |
| Bonus 5: Docker on EC2, nodes on different machines | done (4 instances, 2 nodes each) | `cloud/demo.sh` on 4 instances (2026-12-13), [`docs/cloud.md`](docs/cloud.md) |
| At least 8 nodes on screen, started, killed and restarted one by one | done | `cloud/demo.sh`, local tmux in [`docs/testing.md`](docs/testing.md#eight-local-nodes-in-tmux) |

## Known limitations

- Right after an owner dies, a `Lookup` can still return it and fail, for about one
  stabilize interval; the next one finds the file on the successor.
- Replicas left on nodes that are no longer in the owner's successor list are never deleted.
- No authentication or encryption: anyone who can reach a node's port can use it.

More, with the reasons: [Known limits](docs/design.md#known-limits).

## Bonus 4: Chord + Kademlia

The Chord node with Kademlia routing (k-buckets, alpha parallel lookups, a final linear
search on the ring) and the measurements that compare it with Chord are on branch
`Lab03-kademlia`, kept apart so that this one stays the plain Chord of the assignment:

```sh
git fetch origin Lab03-kademlia
git switch Lab03-kademlia
```

There, `lab03/README.md` explains how to run the hybrid client and the benchmark, and
`lab03/KADEMLIA.md` has the design, the results and the answers to the three questions.

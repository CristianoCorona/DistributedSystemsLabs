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

# Lab 3 — Chord + Kademlia (bonus 4)

This branch, `Lab03-kademlia`, holds bonus 4: a clone of our Chord node that keeps Chord
ownership and uses Kademlia routing (k-buckets, alpha parallel lookups, a final linear search
on the ring), plus the harness that measures it against plain Chord. The design, the method,
the results and the answers to the three questions of the assignment are in
[KADEMLIA.md](KADEMLIA.md).

The main Lab 03 code (base Chord, bonus 3 robust storage, bonus 5 cloud) is on branch
`Lab03-aron`. This branch starts from the base before bonuses 3 and 5, so it has no replicas
and no cloud scripts: the last step of `test.py` (file survives the death of its owner) fails
here on purpose, the basic steps pass with both clients.

## Getting the branch

```sh
git fetch origin Lab03-kademlia
git switch Lab03-kademlia
cd lab03
```

## Running the hybrid client

`chordkad_client` takes the same flags and commands as `chord_client`, plus `-k` (bucket size),
`--alpha` (parallel queries per round) and `--improve` (the improvements of KADEMLIA.md, on by
default; `--improve=false` gives the plain hybrid).
`Lookup` also prints the cost of the Kademlia phase and of the linear phase.

```sh
go build -o chordkad ./cmd/chordkad_client
./chordkad -a 127.0.0.1 -p 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
./chordkad -a 127.0.0.1 -p 4171 --ja 127.0.0.1 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
```

## Demo

`demo/demo.sh` opens one tmux window with 8 hybrid nodes on localhost (needs tmux). Pane 1
creates the ring, the others join through it 2 s apart. In a pane, type the usual commands;
**Ctrl+C** kills that node, **Enter** restarts it and it joins the ring again. Sample files
(`hello.txt`, `kademlia.txt`, `file1.txt` … `file5.txt`) are ready in the directory the nodes
run from (`/tmp/demo-chordkad`).

```sh
demo/demo.sh                  # 8 hybrid nodes
IMPL=chord demo/demo.sh       # the same with plain Chord, to compare
tmux kill-session -t demo-chordkad
demo/bench-quick.sh           # Chord vs plain vs improved hybrid, 32 nodes, about 30 s
```

Options (environment variables): `NODES`, `BASE_PORT` (default 4170), `JOIN_DELAY` (seconds
between joins, default 2), `FLAGS` (extra client flags, e.g. `FLAGS="-k 4 --alpha 2"`).

What to show:

1. `StoreFile hello.txt` in one pane, `Lookup hello.txt` in another. Besides the owner and the
   content, `Lookup` prints the cost of the two phases, e.g.
   `Owner found after 1 Kademlia rounds (3 FindClosest RPCs) and 1 linear steps (early stop: true)`.
2. `PrintState`: successors and predecessor as in Chord, and the non-empty **K-buckets** in
   place of the finger table (bucket 159 = the other half of the ID space).
3. Ctrl+C on a node, a `Lookup` from another pane a few seconds later, Enter to bring the node
   back. A file stored on the killed node is lost: replicas (bonus 3) are not on this branch.

## Tests

```sh
go vet ./...
go test -race ./...
CLIENT=./cmd/chordkad_client python3 test.py   # the hybrid client
python3 test.py                                # plain Chord
```

What the tests cover, and how the benchmark checks every lookup against the true owner:
[docs/testing.md](docs/testing.md).

## Measurements

The harness starts the rings in one process and compares Chord with the clone (lookup steps,
latency, RPCs and memory, lookups after killing 10% and 25% of the nodes). The results used in
KADEMLIA.md are already in [bench-results/](bench-results/); these commands regenerate them.

```sh
go run ./cmd/bench -sizes 8,16,32,64,128 -out bench-results      # main run, about 25 min
go run ./cmd/bench -sizes 64 -impls kad-plain,kad-pb,kad-bs,kad-sj,kad -kill "" -out bench-results/ablation
go run ./cmd/bench -static -out bench-results                     # linear phase, under 1 s
python3 cmd/bench/plot.py bench-results                           # charts, needs matplotlib
```

`go run ./cmd/bench -h` lists every option (ring sizes, RPC delay, k, alpha, intervals, seed).

# Design notes

This file explains *why* the code is the way it is. The code comments explain *what* each
piece does; this file does not repeat them. The protocol is the one of the Chord paper
(Stoica et al., IEEE/ACM ToN 2003); section numbers below refer to it. Assignment text:
[assignment.md](assignment.md).

## Project structure

| Package | What it does | Knows about |
|---|---|---|
| `internal/chord` | the ring: IDs, successor list, predecessor, finger table, the periodic tasks, the iterative lookup, and the `Node` RPCs | nothing else |
| `internal/filestore` | the files a node stores, with their role (primary or replica), replication and handover, and the `FileStore` RPCs | `chord.Call` only |
| `cmd/chord_client` | flags, the command loop, and the wiring between the two packages | both |

`chord` only answers "which node owns this ID?", and `filestore` never asks it: the client
decides where a file goes. The two packages meet in two callbacks that the client sets before
the RPC server starts:

- `Node.OnPredecessorNotify`: called when our predecessor notifies us; the client uses it to
  promote replicas and hand files over (see [Robust storage](#robust-storage-bonus-3)).
- `FileStore.ReplicaTargets`: returns our successor list without ourselves, the nodes that
  hold our replicas.

With callbacks, `chord` does not import `filestore`, so the protocol can be tested (and was
cloned for bonus 4) without the storage.

Both RPC services, `Node` and `FileStore`, are registered on one `rpc.Server`, so each node
listens on a single port (`-p`).

## Identifiers and intervals

- **IDs.** A node's ID is the SHA-1 of `"<ip>:<port>"` (the `-a` address, not `-b`), as the
  assignment asks; a file's key is the SHA-1 of its name. Both are `*big.Int` in
  [0, 2^160). `-i` overrides the node ID, read as hexadecimal (at most 40 digits), the usual
  way to write a SHA-1 digest.
- **Ownership.** A key belongs to its successor: the first node whose ID is equal to or
  follows the key clockwise. So a node owns the keys in `(predecessor, self]`.
- **`InInterval(start, end, id, inclusiveEnd)`** is the assignment's `between`. When
  `start == end` it returns the whole ring (minus `start`, unless the end is inclusive): in
  a ring of one node our successor is ourselves, and we must own every key.

## Concurrency

Each `Node` has **one mutex** for its routing state (successors, predecessor, fingers). RPC
handlers and the three periodic tasks run in their own goroutines, so every access takes it.

**The lock is never held across an RPC.** A remote node may be slow, dead (500 ms timeout),
or calling us back: holding our lock while we wait for it would block all our other
goroutines, or deadlock when two nodes call each other. Every task follows the same pattern:
copy what it needs under the lock, release it, make the RPCs, take the lock again to store
the result.

There is one exception. `NewNode` returns the node **locked**, and `Create` or `Join` unlock
it. The RPC server must start before `Join` (our successor starts sending us RPCs as soon as
it knows us), but a node without a successor cannot answer them. With the lock held, early
requests simply wait. `Join` makes its lookup RPCs with the lock held; this is safe because
no other node knows about us yet. That is also why `Join` calls the plain function
`findSuccessorFrom`, not the method `FindSuccessorIterative`, which would take the lock again.

The file store has its own locks (`mu` for the map, `writeMu` for writes, `transferMu` for
handovers); none of them is held across an RPC either.

## RPC transport

`net/rpc` over TCP, with `gob` encoding (it can send `*big.Int` as it is). `chord.Call` is the
helper suggested by the assignment, used by every RPC in the program:

- **A new connection per call.** Simpler than a connection cache, and a dead node never
  leaves a broken cached connection behind. The cost (one TCP handshake per RPC) is
  negligible at our scale.
- **One deadline for the whole call** (dial, send, reply): 500 ms by default, `--rt` to change
  it. Without it, a call to a crashed machine would block a periodic task, or the user's
  `Lookup`, for the OS's TCP timeout (minutes). The deadline is also our failure detector: a
  node that does not answer within it is treated as dead.

| RPC | Called by | Reply |
|---|---|---|
| `Node.FindSuccessor` | a lookup, at each hop | the owner of the ID, if it is our successor; otherwise the closest preceding node we know |
| `Node.GetNeighbors` | `Stabilize`, a lookup routing around a dead hop | our predecessor and our successor list |
| `Node.GetPredecessor` | `CheckPredecessor`, as a ping | our predecessor |
| `Node.Notify` | our predecessor's `Stabilize` | empty |
| `FileStore.StoreFile` | the `StoreFile` command; a handover (`TransferTo`) | the number of successors that confirmed a replica |
| `FileStore.StoreReplica` | the owner, when it stores a file or in `SyncReplicas` | empty |
| `FileStore.GetFile` | the `Lookup` command | the content, and whether it came from a replica |
| `FileStore.ListFiles` | the owner's `SyncReplicas` | every name we store, with its SHA-1 and role |

`NodeRPC` and `FileStoreRPC` wrap `Node` and `FileStore` because `net/rpc` expects every
exported method of a registered value to have the RPC signature.

## Ring maintenance

### Create and join

`Create` sets every finger and the successor to the node itself, as the assignment asks.
`Join` (§IV.E.1) asks the given node for the successor of our own ID and takes it as our
successor; nothing else. The predecessor stays nil, and the successor list and fingers are
filled in by the periodic tasks. Our successor learns about us at our first `Stabilize`.

**Duplicate IDs.** If the lookup for our ID returns a node with exactly our ID and another
address, the ID is taken (two equal `-i`): `Join` fails with `node ID already in use` and the
client exits with status 1. Two nodes with the same ID would both claim the same keys, and
`Stabilize`/`Notify` cannot order them. The same address and ID is accepted: it is this very
node restarted before the ring noticed it died. The check is best effort: two nodes joining
with the same ID at the same moment both get in.

### Stabilize, with a successor list

Every `--ts` ms (Fig. 6, with the successor list of §IV.E.3):

1. Call `GetNeighbors` on the successors in order, and keep the first that answers. Skipping
   dead successors is what keeps the ring connected after a crash.
2. If its predecessor `x` lies in `(self, successor)`, a node joined there: `x` becomes our
   successor (only if it answers).
3. New successor list = successor + the successor's own list, cut to `r` entries, stopping
   when it wraps around to us (rings with fewer than `r + 1` nodes).
4. `Notify` the successor.

`GetNeighbors` returns the predecessor and the successor list in one reply, so one round trip
serves as liveness check, step 2 and step 3. If **all** `r` successors are unreachable, the
node falls back to being alone; the paper assumes this does not happen (`r` consecutive
nodes failing within one round).

### Notify

A node adopts the caller as predecessor if it has none, or if the caller lies in
`(predecessor, self)`. Then, if the caller **is** the predecessor, the client's hook runs, in a
new goroutine and without the lock (it makes RPCs, and the caller is waiting for our reply).
It runs at every `Notify` from the predecessor, not only when it changes: the hook is cheap
when there is nothing to do, and running it periodically also catches files stored here in
the short window before the ring noticed a join.

### Fix fingers

Every `--tff` ms one finger is refreshed, cycling through 1 to 160: finger `i` is the
successor of `(self + 2^(i-1)) mod 2^160`. A full round takes `160 × tff` (48 s with
`--tff 300`). Until then fingers can be empty (`nil` in `PrintState`) or stale, even finger 1
(it may still show the successor we had when it was last refreshed). That only costs speed:
lookups are correct as long as the successor lists are, and the successor list, not
finger 1, is what lookups and `Stabilize` use for the next node.

### Check predecessor

Every `--tcp` ms, ping the predecessor (`GetPredecessor`); if it does not answer, set it to
nil, so that the next live node that notifies us can take its place. The pointer is compared
after the RPC: if a new predecessor notified us in the meantime, it is not erased.

## Lookup

The lookup is **iterative**, as the assignment recommends (§2.3.2): the node that runs the
lookup asks each hop for the next one and contacts it itself. A hop answers from local state
only (`FindSuccessor`): "the key is in `(me, my successor]`, here is the owner", or "ask this
closer node". Iterative lookups make failures visible to the node that started the lookup,
which can route around them.

- **`closestPrecedingNode`** scans the fingers **and the successor list** (§IV.E.3): right
  after a join the fingers are empty, but the successors already let the lookup progress.
  If no known node precedes the key it returns the successor, **never the node itself**: a
  node that answers "ask me" makes the caller ask it again until `maxSteps`.
- **Dead hops.** If a hop does not answer, the lookup asks the previous hop for its successor
  list and continues from the first live one. If the key lies between the previous hop and
  that live successor, the live successor is the owner (the dead nodes in between no longer
  count). Walking along successors is always correct, only slower than fingers, so a stale
  finger costs a detour, not a failed lookup. The dead node is also removed from our own
  finger table (`forgetNode`), so the next lookups avoid it before `FixFingers` gets there.
- **`maxSteps` = 100.** A working ring needs O(log N) steps; reaching 100 means the routing
  state is inconsistent, and the lookup returns an error instead of looping forever.

`StoreFile` and `Lookup` hash the **file name**, not the path: `StoreFile /tmp/a.txt` and
`Lookup a.txt` are the same file, because `Lookup` only gets a name.

## File storage

- **One directory per node**, `filestore/<ip>_<port>/`, so several nodes started from the same
  directory (`test.py`, a local demo) never share or overwrite files.
- **Plain names only.** A name from the network that is not a plain name (`../x`, `a/b`, `.`,
  empty) is refused with `invalid file name`, so a remote node cannot write outside the
  store's directory.
- **Atomic writes.** Write to a temporary file in the same directory, then rename it over the
  final name (the Lab 01 and Lab 02 pattern): a concurrent `GetFile` sees the old or the new
  file, never a half-written one.
- **The in-memory map is the source of truth.** A node serves only the files it stored since it
  started. Files left on disk by an earlier run are ignored: after a restart, the node may no
  longer own them, and the ring gives them back through the handover anyway.

## Robust storage (bonus 3)

Requirement: a stored file stays accessible as long as the ring is connected, even when nodes
fail. We follow §V.A of the paper: replicate each key on the `r` nodes that succeed its owner.

**Roles.** Every stored file has one role on each node: **primary** on the owner of its key,
**replica** on each node of the owner's successor list. On disk there is a single file per
name whatever its role: promoting or demoting only changes the map. A file has `r + 1` copies
on consecutive nodes, and the successor list is exactly the order in which nodes take over
keys when owners die.

**Storing.** The `StoreFile` RPC stores the primary, then sends `StoreReplica` to every
successor **in parallel** and waits for the confirmations for at most 250 ms (below the
500 ms RPC timeout of the caller). The command prints how many replicas were confirmed. A
replica not confirmed in time is not lost: the periodic sync sends it again.

**A replica never overwrites a primary.** `StoreReplica` is ignored on a node that holds the
file as primary: during a handover the new owner can replicate back to us before we have
demoted our copy, and the owner's copy must win.

**Periodic sync (anti-entropy).** Every `--ts` ms, `SyncReplicas` asks each successor for its
file list with hashes (`ListFiles`, one small RPC) and sends only the primaries that are
missing there or have another content. In a stable ring this sends nothing. Comparing with
what the successor actually holds, instead of remembering what we sent, repairs every case
with no extra state: a new successor, a restarted node with an empty store, a replica whose
synchronous send timed out, a promoted file whose new successors have no copy yet.

**When the ring changes** (the hook that runs at every `Notify` from the predecessor, with
`owned` = "the key is in `(predecessor, self]`"):

1. **Promote.** A replica whose key is now ours means its owner, a node between our old and
   our new predecessor, has died. It becomes primary, and `SyncReplicas` re-creates its
   replicas on our successors.
2. **Hand over.** A primary whose key is no longer ours belongs to the predecessor (it joined
   in front of us, or came back after a restart). We send it with `StoreFile` and then
   **demote** our copy to replica instead of deleting it: we are the new owner's successor,
   so we are exactly one of the nodes that must keep a copy. Each file is demoted only after
   the receiver has confirmed it, so a handover that fails half way is retried at the next
   `Notify`. `demote` checks the hash: if a client stored a newer version here meanwhile, it
   stays primary. `TryLock` lets only one handover run at a time.

**Lookups during a failure.** `GetFile` serves replicas too: right after the owner dies, the
lookup can already land on its successor, which has not promoted its copy yet. The `Lookup`
output then says `served from a replica`.

Life of a file, with `r = 3` and nodes A → B → C → D → E on the ring:

```
StoreFile, key owned by B     B primary, C D E replicas
B crashes                     C's new predecessor is A: C promotes its replica  -> C primary, D E replicas
                              C's next SyncReplicas sends a replica to F        -> C primary, D E F replicas
B restarts and rejoins        C hands the file over to B and demotes its copy   -> B primary, C D E F replicas
```

The last line shows a limit: F's copy is now outside B's successor list and is never removed
(see [Known limits](#known-limits)).

**What it guarantees.** A file survives as long as one of its `r + 1` holders is alive at
every moment, which is the case if fewer than `r + 1` **consecutive** nodes die before the
ring repairs itself (one stabilize round to skip the dead nodes, one more to sync the
replicas). With `-r 4` the cloud demo can stop a whole instance (two nodes) without losing a
file.

## Cloud (bonus 5)

Nothing in the protocol is specific to the cloud; the deployment needed two flags:

- **`-b`**, the address to listen on, when it differs from `-a`, the address the node
  advertises (and hashes for its ID). In a Docker container on EC2, `-a` is the instance's
  private IP, which only the host has: the container listens on `-b 0.0.0.0` and Docker
  publishes the port. `-b` defaults to `-a`, so local runs are unchanged.
- **`--rt`**, the RPC timeout: 500 ms is fine within one region; nodes in different regions
  would need more.

Setup, scripts and the demo: [cloud.md](cloud.md).

## Other decisions

- **Flags.** The `flag` package accepts both `-ja` and `--ja`, so the assignment's examples
  work as written. Every value is validated against the ranges of the assignment; an invalid
  one prints the rule and exits with status 1. A failed join (wrong address, ID in use) also
  exits with status 1, so scripts can tell that the node is not running.
- **Commands** accept the assignment's names, lower case and a short alias (`lu`, `sf`, `ps`,
  `h`, `q`). An empty line does nothing; EOF on stdin quits like `Quit`.
- **Logs** go to `chord_client.log` in the working directory, so stdout holds only command
  output (which `test.py` reads).
- **`PrintState`** prints consecutive equal fingers once, as a range (`1-43: node`), which the
  assignment allows.
- **`Node.Files`** is unused: it comes from the assignment's skeleton, and the files live in
  the `filestore` package instead.

## Known limits

- **Lookup right after a crash.** For about one stabilize interval after an owner dies, its
  predecessor still has it as successor, so `Lookup` can return the dead node and fail with
  `connection refused` (locally) or a timeout (on EC2). The next `Lookup`, after the
  predecessor's `Stabilize` has skipped the dead node, reaches the successor and its replica.
  `FindSuccessor` answers from local state and does not ping the successor it returns.
- **Stale replicas are never removed.** A node that falls off an owner's successor list (the
  ring grew in between) keeps its replica forever. It is harmless for correctness (lookups go
  to the owner, and a replica never overwrites a primary), but it costs disk.
- **More than `r` consecutive failures** within one round can split the ring: a node whose
  successors are all dead falls back to being alone.
- **Concurrent `StoreFile` of the same name**: the last write wins; there are no versions.
- **No security.** Any host that can reach a node's port can store files, read them or join
  the ring; there is no authentication or encryption. On AWS the ports are open only inside
  the security group.
- **The duplicate-ID check is best effort** (see [Create and join](#create-and-join)).
- **No graceful leave.** `Quit` and Ctrl+C look the same as a crash to the other nodes; keys
  move only through promotion.
- The ticker goroutines do not exit when the tickers are stopped; this only happens when the
  process is about to exit anyway.

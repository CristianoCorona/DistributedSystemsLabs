# Lab 4 — Raft

A Raft replicated log in Go, following Figure 2 of the extended Raft paper.
All four parts are implemented: leader election (2A), log replication (2B),
persistence (2C) and log compaction with snapshots (2D).

Based on the MIT 6.5840 lab skeleton. Our code lives in `src/raft/raft.go`.
The other files (`config.go`, `test_test.go`, `persister.go`, `labrpc`,
`labgob`) are unchanged.

Assignment text: [`lab_description.md`](docs/lab_description.md).

## Run the tests

All commands run from `src/raft`. `go.mod` pins Go 1.27.4.

```bash
go test                       # all parts, about 6 minutes
go test -run 2A               # one part: 2A, 2B, 2C or 2D
go test -race                 # same suite with the race detector
go test -run TestReliableChurn2C -count 5   # repeat one test to catch flakiness
```

## Results

Measured on 15 Dec 2026 at commit `5316b05` (4-core Linux machine):

| Part | Tests | Result | Time (s) |
|---|---|---|---|
| 2A leader election | 3 | pass | 13.1 |
| 2B log replication | 10 | pass | 45.0 |
| 2C persistence | 8 | pass | 130.7 |
| 2D snapshots | 7 | pass | 171.9 |
| **Total** | **28** | **pass** | **6m01s real, 19.9 s CPU** |

- With `-race`, the full suite passes in 5m36s and reports no data races.
- 2B alone takes 44.8 s of real time and 1.0 s of CPU, below the 1 minute
  and 5 s limits.
- `TestReliableChurn2C` passed 6 out of 6 repeated runs. `TestBackup2B` and
  `TestCount2B` passed 3 out of 3.

## Design in short

- **Timers**: one `ticker()` goroutine wakes every 10 ms and compares
  timestamps under the lock, with no `time.Timer`. The election timeout is
  random between 300 and 450 ms. The leader sends heartbeats every 100 ms,
  the most the tester allows (10 per second).
- **Elections**: these follow Figure 2, including the election restriction
  (§5.4.1). A candidate counts votes under `rf.mu` and ignores stale replies,
  that is, replies that arrive after its role or term has changed.
- **Replication**: one RPC per follower, carrying entries from `nextIndex`
  onwards. A follower truncates its log only at the first real conflict, so
  a delayed, shorter AppendEntries cannot erase good entries.
- **Commit**: the leader commits index N only if a majority has
  `matchIndex >= N` and `log[N]` is from the current term (Figure 8).
- **Fast backup**: on a mismatch, the follower returns `ConflictTerm` and
  the first index of that term. The leader then skips a whole term per round
  trip and retries at the next heartbeat.
- **Persistence**: `currentTerm`, `votedFor`, the log and
  `lastIncludedIndex`/`lastIncludedTerm` are saved with the snapshot, before
  the server replies to the RPC that changed them.
- **Snapshots**: `log[0]` is a sentinel entry standing for
  `lastIncludedIndex`, so Raft index `i` is stored at
  `log[i - lastIncludedIndex]`. The leader sends `InstallSnapshot` when
  `nextIndex <= lastIncludedIndex`. The follower keeps the tail of its log
  if it matches the snapshot. It delivers the snapshot on `applyCh` only if
  the snapshot is ahead of what it has already applied.
- **Locking**: the lock is never held while sending an RPC or writing to
  `applyCh`. After taking the lock again, the code checks that the term and
  role are unchanged.

## Known limitations

- Cluster membership is fixed: there are no configuration changes (§6 of
  the paper), which the assignment does not require.
- If a delayed AppendEntries arrives, `commitIndex` can move backwards
  (this follows the `min` in Figure 2 literally). This is harmless, because
  `lastApplied` never decreases.

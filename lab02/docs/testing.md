# Testing

What each test does is written in its own comment; this file explains
the strategy, which properties are covered, and how we know the tests
are meaningful.

## Two layers

| Layer | Where | What it covers | Speed |
|---|---|---|---|
| Unit tests | `src/mr/coordinator_test.go` | the coordinator's scheduling logic, with a fake clock and no RPC | ~1 s |
| Unit tests | `src/mr/worker_test.go` | the worker's file handling, in temporary directories | < 1 s |
| End-to-end tests | `src/main/test-mr.sh` (from the lab) | real processes, plugins and files: output correctness, parallelism, crashes | minutes |

Unit tests come first because they pinpoint the faulty rule (e.g. "map
task 3 was assigned twice") while `test-mr.sh` only reports that the
final output is wrong.

From `lab02/`:

```bash
(cd src && go test -race -v ./mr/)
(cd src/main && bash test-mr.sh)
```

## Properties covered by the unit tests

| Property | Tests |
|---|---|
| Reduce tasks start only after every map task is done | `TestMapsAreAssignedFirst`, `TestFullJobSequence` |
| A task in progress for more than 10 s is re-assigned (boundary included) | `TestTimeoutReassignsTask` |
| A re-assigned task gets a fresh deadline | `TestReassignedTaskRestartsTimer` |
| Each task is counted once, whatever the number of reports | `TestReportCountsEachTaskOnce` |
| Malformed reports are ignored without changing the state | `TestReportIgnoresInvalidArgs` |
| The job is done only when every task is done | `TestFullJobSequence`, `TestDoneWithNoReduceTasks` |
| Without failures each task is assigned exactly once, under concurrency | `TestConcurrentWorkersRunEachTaskOnce` |
| An unset reply means "wait" | `TestZeroReplyMeansWait` |
| Map output is split by `ihash`, with no pair lost | `TestDoMapPartitionsByKey` |
| Every bucket gets a file, even an empty one | `TestDoMapCreatesEmptyFiles` |
| An unreadable input is an error and produces no file | `TestDoMapMissingInput` |
| A re-executed map task replaces the files of an earlier attempt | `TestDoMapReplacesEarlierAttempt` |
| Reduce groups values by key: one `key value` line per key, each key in one file, correct counts | `TestDoReduceGroupsAndCounts` |
| A reduce task with a missing input fails and writes nothing | `TestDoReduceMissingIntermediate` |
| A failed reduce attempt does not damage an earlier output | `TestDoReduceFailureKeepsOldOutput` |
| A truncated intermediate file is an error, not a shorter file | `TestReduceHelperCorrupted` |

## Mutation check

Not run yet on this version of the code.

## End-to-end tests (`test-mr.sh`)

The script is provided by the lab and is not modified. According to the
assignment, it checks that the wc and indexer applications produce the
correct output on the `pg-*.txt` files, that map and reduce tasks run in
parallel, and that the job recovers from workers that crash; the hints
add that it checks that no extraneous tasks are scheduled when no worker
crashes. The test names are those printed by the script.

| Test | Result |
|---|---|
| wc | PASS |
| indexer | PASS |
| map parallelism | PASS |
| reduce parallelism | PASS |
| job count | PASS |
| early exit | PASS |
| crash | PASS |

Last run: 2026-11-29, three full runs with the race detector (the script's
default).

The crash test depends on random crashes, so a single pass does not
prove the implementation always passes. The lab grades with
`test-mr-many.sh`, which repeats the script with a timeout:

```bash
(cd src/main && bash test-mr-many.sh 10)
```

Not run yet.
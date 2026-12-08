# Testing

What each test does is written in its own comment; this file explains
the strategy, which properties are covered, and how we know the tests
are meaningful.

## Two layers

| Layer | Where | What it covers | Speed |
|---|---|---|---|
| Unit tests | `src/mr/coordinator_test.go` | the coordinator's scheduling logic, with a fake clock and no RPC | ~1 s |
| Unit tests | `src/mr/rpc_test.go` | the choice between the UNIX socket and TCP (`MR_COORDINATOR`) | < 1 s |
| Unit tests | `src/mr/worker_test.go` | the worker's file handling, in temporary directories, and fetches over a real RPC on `127.0.0.1` | ~2 s |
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
| Every request records the worker's address in the `workers` table | `TestRequestTaskRecordsWorker` |
| Handing out a task records which worker runs the attempt, and when | `TestAssignmentRecordsWorker` |
| The first map report sets `task.addr` from the report's `Addr`; later reports do not change it | `TestMapReportRecordsAddr` |
| `MR_COORDINATOR` set means TCP at that address; unset or empty means the UNIX socket | `TestCoordinatorAddr` |
| Map output is split by `ihash`, with no pair lost | `TestDoMapPartitionsByKey` |
| Every bucket gets a file, even an empty one | `TestDoMapCreatesEmptyFiles` |
| Every input is read once by the coordinator; an unreadable one is an error naming the file | `TestLoadInputs` |
| A reduce report stores `mr-out-Y` with the reported bytes before the task is done; a second report changes nothing (invariant 2) | `TestReduceReportStoresOutput` |
| If the coordinator cannot store the output, the report fails and the task is not done | `TestReduceReportWriteFails` |
| A map report writes no output file | `TestMapReportWritesNothing` |
| A progress report updates the current attempt's progress and report time; reports from an old attempt or another worker are ignored | `TestProgressReportUpdatesAttempt` |
| A progress report with an invalid type or task ID is ignored without panic | `TestProgressReportInvalidIgnored` |
| The timeout counts from the last progress report: a reporting task is not reassigned after 10 s, a silent one is | `TestReportingTaskIsNotReassigned` |
| No copy for the job count test's spread (completed maps of 2 to 5 s, a running map at 6.5 s) | `TestNoCopyForNormalSpread` |
| Early in the job (only ~2 s maps completed) the 7 s floor prevents a copy at 5.5 s; at 7.5 s a copy is made | `TestNoCopyEarlyInJob` |
| A slow task's copy goes to another worker, never to the one running it, and leaves the original attempt unchanged | `TestCopyGoesToAnotherWorker` |
| Among candidates, the one with the longest estimated time left (LATE) is copied | `TestCopyPicksLongestTimeLeft` |
| At most two backups run at the same time | `TestSpeculativeCap` |
| Progress from both attempts is accepted, others are ignored; a task is late only when both have been silent for 10 s | `TestBothAttemptsReport` |
| The first completion wins (its address, its duration) and clears the backup; the other attempt's report changes nothing | `TestFirstCompletionWins` |
| A fetch-failure reset clears a map's backup; a reduce whose backup fails keeps its original attempt | `TestFetchFailureResetClearsBackup` |
| `MR_SPECULATE=0` gives no copies | `TestSpeculateOff` |
| No copy before any task of that type has completed | `TestNoCopyBeforeAnyCompletion` |
| `Done()` is true only after the job has been done for the exit grace, and workers asking meanwhile get `ExitTask` | `TestDoneWaitsForGrace` |
| A completion for a task the coordinator never handed out is accepted, whatever the attempt (map and reduce) | `TestReportForUnassignedTask` |
| The saved state, loaded after a restart, gives the same states, attempt counters, runs and addresses; restored runs start at the restart | `TestStateRoundTrip` |
| When `RequestTask` or `ReportTask` returns, the file already shows the change; a progress report and a duplicate report do not rewrite it | `TestPersistBeforeReply` |
| A state file of another job (`NReduce`, input names, version) or a corrupt one gives a fresh start | `TestStateMismatchStartsFresh` |
| After a restart, a silent task is reissued above the saved attempt counter; a task whose saved worker reports is kept | `TestRestoredTasksContinue` |
| A restored map address is reset by a fetch failure naming it, and the reset is saved | `TestRestoredAddrIsResetByFetchFailure` |
| Restored runs and attempt-0 reports do not feed the duration statistics; new runs do | `TestRestoredRunsNoDurations` |
| The state file stays during the exit grace (a restart then finds the job done) and is removed when `Done()` returns true, for good | `TestDoneRemovesStateAfterGrace` |
| When twice the mean is the largest term (completed 8 and 9 s), it is the threshold: no copy at 12 s, a copy at 18 s | `TestThresholdTwiceMean` |
| When the longest completed is the largest term (completed 1, 1, 1 and 12 s), it is the threshold: no copy at 9 s, a copy at 13 s | `TestThresholdLongest` |
| A fetch failure of a reduce's original attempt promotes the backup to current; the old original's reports are stale | `TestFetchFailureOfOriginalPromotesBackup` |
| Speculation is on when `MR_SPECULATE` is unset | `TestSpeculateOnByDefault` |
| A map task carries its input in `Content`; a reduce task carries every map's address in `MapAddrs` | `TestRequestTaskSendsContentAndMapAddrs` |
| A fetch failure from the current attempt, at the holder's address, frees the reduce task and resets every map done there, and only those | `TestFetchFailureResetsHolderMaps` |
| A fetch failure from a replaced attempt, or for a done reduce task, changes nothing | `TestFetchFailureStaleAttempt` |
| A fetch failure at another address changes no map, but frees a current reduce attempt (invariant 4) | `TestFetchFailureDifferentAddr` |
| An empty `Addr` never resets maps | `TestFetchFailureEmptyAddr` |
| A second report for maps already reset changes no map and does not count as a reset | `TestFetchFailureAlreadyResetMap` |
| A done map's `addr` is a reporter's address; a map that is not done has an empty `addr` (invariants 1 and 5) | `checkAddrInvariants`, in the four fetch-failure tests above that change state |
| The second reset of the same worker logs an error naming it and the security group | `TestSecondResetLogsError` |
| `Worker.FetchIntermediate` returns a file byte for byte, and an error for a missing one | `TestFetchIntermediateOverRPC` |
| A refused connection fails at once, without retries, and returns the map and address to report | `TestFetchWithRetryReportsFetchError` |
| Other fetch errors are retried 3 times | `TestFetchRetriesOtherErrors` |
| After a failed fetch the reducer uses its own copy of `mr-X-Y` if it has one; otherwise the error stands | `TestFetchOrLocalFallsBack` |
| Once every reduce task is done the job is done, even with map tasks reset | `TestAllReducesDoneEndsJob` |
| A loopback or unspecified advertised address is refused only with a coordinator on another machine | `TestCheckAdvertised` |
| The progress reporter sends the latest value every interval while a task runs, and nothing after it stops | `TestProgressReporterIsPeriodic` |
| Map progress is 0.5 when `mapf` returns and ends at 1; reduce progress goes through its thirds and ends at 1; neither goes back | `TestTaskProgressStages` |
| `MR_SLOW` is parsed as a duration; unset, invalid or negative means no slowdown | `TestSlowdown` |
| The `MR_SLOW` wrapper passes every progress value on and sleeps once, when the stage is first reached | `TestSlowAt` |
| A call reaches a coordinator that appears a few hundred milliseconds after the first try | `TestCallRetryWaitsForCoordinator` |
| A call gives up with `errUnreachable` after `coordinatorWait` | `TestCallRetryGivesUp` |
| An error returned by the handler is not retried | `TestCallRetryHandlerError` |
| The reply is zeroed before the call, so fields the handler does not set are not stale | `TestCallRetryZeroesReply` |
| A re-executed map task replaces the files of an earlier attempt | `TestDoMapReplacesEarlierAttempt` |
| Reduce groups values by key: one `key value` line per key, each key in one file, correct counts | `TestDoReduceGroupsAndCounts` |
| A reduce task with a missing input fails and writes nothing | `TestDoReduceMissingIntermediate` |
| A failed map attempt leaves no temporary file and does not damage an earlier output | `TestDoMapFailureKeepsOldOutput` |
| A failed reduce attempt does not damage an earlier output | `TestDoReduceFailureKeepsOldOutput` |
| A reduce attempt that fails after creating its temporary file removes it | `TestDoReduceFailureRemovesTempFile` |
| A truncated intermediate file is an error, not a shorter file | `TestReduceHelperCorrupted` |

## Mutation check

To check that the tests distinguish correct from incorrect code, one bug
at a time was introduced in `coordinator.go` or `worker.go` and the unit
tests were run. The table is the basic-part run: 2026-11-29, on commit
`4cb05e0` plus the two cleanup tests below, not on the merge 1 changes
(worker ID, `task.addr`, `MR_COORDINATOR`). Later runs are summarized after
it.

| Mutant | Caught by |
|---|---|
| `>=` instead of `>` in the timeout check | `TestTimeoutReassignsTask` |
| late tasks never re-assigned | `TestTimeoutReassignsTask`, `TestReassignedTaskRestartsTimer` |
| no `done` check in `ReportTask` (double counting) | `TestReportCountsEachTaskOnce` |
| `Done` ignores the map tasks | `TestDoneWithNoReduceTasks` |
| reduce phase starts with one map task still running | `TestFullJobSequence` and three others |
| `attempt` not incremented | `TestMapsAreAssignedFirst`, `TestTimeoutReassignsTask`, `TestReassignedTaskRestartsTimer` |
| `startTime` not updated on re-assignment | `TestReassignedTaskRestartsTimer` |
| `NReduce` / `NMap` not sent | `TestMapsAreAssignedFirst` / `TestFullJobSequence` |
| every key sent to bucket 0 | `TestDoMapPartitionsByKey` |
| map temp files not removed on failure | `TestDoMapFailureKeepsOldOutput` |
| map output written in place, without temporary files | `TestDoMapFailureKeepsOldOutput` |
| reduce temp file not removed on failure | `TestDoReduceFailureRemovesTempFile` |
| no grouping / no sorting before grouping | `TestDoReduceGroupsAndCounts` |
| missing intermediate file skipped | `TestDoReduceMissingIntermediate`, `TestDoReduceFailureKeepsOldOutput` |
| truncated file treated as end of file | `TestReduceHelperCorrupted` |
| wrong output format (`%v: %v`) | `TestDoReduceGroupsAndCounts` |
| last map task's file not read / first value of each key dropped | `TestDoReduceGroupsAndCounts` |
| reduce output written to the current directory instead of `dir` | `TestDoReduceGroupsAndCounts` |

`TestDoMapFailureKeepsOldOutput` and `TestDoReduceFailureRemovesTempFile`
were added because of this check: without them the three cleanup and
atomicity mutants survived, since the existing failure tests fail before
any temporary file is created. They make the task fail later by turning
the final file name into a directory, so that the rename fails.

Later runs, on the new code of each advanced part:
- **2.1, merge 2** (fetch and fetch-failure recovery): 11 of 12 mutants
  killed; the survivor is equivalent (it does not change behaviour).
- **2.3, speculation rule**: every mutant killed, after four tests were
  added.
- **2.2, state persistence**: no `persist` in `RequestTask`, no `persist`
  in `ReportTask`, `Addr` not restored, and the state file removed too
  early: all killed by unit tests.

## Restart tests (`test-mr-restart.sh`, 2.2)

Written by Joon for 2.2 and adapted to our worker logs. It kills the
coordinator with `kill -9` in three jobs (wc in the map phase, wc in the
reduce phase, jobcount in the map phase), checks that no worker exits
during the outage, restarts the coordinator with the same command, and
checks that it continues from the saved state, that the output is correct,
that no map runs twice (jobcount), that every worker exits with status 0,
and that the state file is removed at the end.

```bash
(cd src/main && bash test-mr-restart.sh)
```

Last run: 2026-12-01, 5 of 5 passed.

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

Last run: 2026-12-01, on `Lab02-advanced` with everything merged (2.1,
2.2, 2.3), `bash test-mr-many.sh 10`: all 10 trials passed.

History of the crash test duration (limit 120 s): 35 to 52 s on commit
`4cb05e0`; 89 to 141 s, with one failure on the limit, before the local
fallback of merge 2, and 32 to 54 s with it; 33 to 80 s after the output
upload (merge 3).

The crash test depends on random crashes, so a single pass does not
prove the implementation always passes. The lab grades with
`test-mr-many.sh`, which repeats the script with a timeout:

```bash
(cd src/main && bash test-mr-many.sh 10)
```

See "Last run" above.

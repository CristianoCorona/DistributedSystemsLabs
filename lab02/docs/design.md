# Design notes

This file explains *why* the code is the way it is. The code comments
explain *what* each piece does; this file is not repeated there.

## Task life cycle

Every map and reduce task is in one of three states:

```
          assigned                     first report
  idle ─────────────▶ inProgress ─────────────────────▶ done
   ▲ ▲                  │   ↺ no report for 10 s:        │
   │ │                  │     re-assigned (new attempt)  │
   │ └──────────────────┘                                │
   │   fetch failure (reduce: its last attempt dropped)  │
   └─────────────────────────────────────────────────────┘
       fetch failure at the holder (map: its output is lost)
```

- A task in progress whose attempts have not reported for 10 s is
  re-assigned: it stays in progress, with a new attempt number. Workers
  report progress every second while a task runs, so only a silent worker
  times out (2.3).
- A reduce attempt that cannot fetch its input is dropped. If it was the
  task's only attempt, the task goes back to idle (2.1).
- A done map goes back to idle when a reducer cannot fetch its output from
  the worker that holds it (2.1).

Reduce tasks are only assigned once every map task is `done`,
because each reduce task reads the output of all map tasks.

## RPC interface

| RPC | Sent by the worker when | Reply |
|---|---|---|
| `Coordinator.RequestTask` | it is ready for work | `MapTask`, `ReduceTask`, `WaitTask` or `ExitTask`, plus the fields that task needs |
| `Coordinator.ReportTask` | all output files of its task have been renamed to their final names; a reduce report carries the bytes of `mr-out-Y` in `Output` | empty, or an error if the coordinator could not store the output |
| `Coordinator.ReportFetchFailure` | a reduce task could not fetch a map's output, even after retrying | empty |

Served by each worker, called by reducers:

| RPC | Called when | Reply |
|---|---|---|
| `Worker.FetchIntermediate` | a reduce task needs `mr-X-Y` | the file's bytes, or the error (missing file included) |

Every request and report carries the worker's `WorkerID`
(`hostname-pid-random`, chosen once at startup). The coordinator records
each worker's `Addr` in its `workers` table. A map report carries the
reporter's own `Addr`, which the coordinator stores in the task
(`task.addr`). It is taken from the report, not looked up in `workers`,
because in 2.2 a restarted coordinator may receive a report for an old
assignment from a worker it has never seen.

A map task's reply carries its input in `Content`: `MakeCoordinator`
reads every input file once (`loadInputs`), so workers need no copy of the
inputs, and `RequestTask` does no disk I/O under the lock. `newCoordinator`
stays I/O-free for the unit tests. A reduce task's reply carries
`MapAddrs[X]`, the address that serves `mr-X-Y`.

The reducer still writes `mr-out-Y` in its own `MR_DATA_DIR`, then sends its
bytes in `ReportTaskArgs.Output`. On a report for a reduce task that is not
done, the coordinator stores them in its output directory (`c.outDir`, `.`
from `newCoordinator`, replaced by a temporary directory in unit tests), and only then
marks the task done. So the whole output of a finished job is on the
coordinator's machine (invariant 2 of the 2.1 design doc). The write uses
a temporary file and a rename, like the workers' writes. It happens
outside `c.mu`: the handler checks the task under the lock, releases it,
writes, and takes the lock again to mark the task done (first report
wins). Two concurrent reports for the same task both write, which is
harmless: reduce is deterministic and the rename is atomic. If the write
fails, the task stays not done, the worker's call gets the error, and the
task is reassigned after the timeout. With `test-mr.sh` the coordinator
and the workers share `.` and write identical `mr-out-Y` files.

## Fetching and worker failures

Intermediate files stay in the worker's `MR_DATA_DIR`. Every worker serves
them with `Worker.FetchIntermediate`, on its own `rpc.Server` (the
coordinator uses the default one), at `MR_WORKER_ADDR`. This happens in
every mode, so `test-mr.sh` exercises the same path as a multi-machine run.
A reducer fetches `mr-X-Y` from `MapAddrs[X]` and decodes it in memory. A
fetch is tried 3 times, 1 s apart; each try has a 1 s connect timeout and a
10 s limit for the whole call. A refused connection is not retried: nobody
listens on that port any more.

If the fetch fails, the reducer uses its own `MR_DATA_DIR/mr-X-Y` if it
exists. That is the case when it ran map X itself, or when the directory is
shared, as in `test-mr.sh`. Any copy is correct, because map is
deterministic and files are renamed atomically. The fetch still comes
first, so `test-mr.sh` keeps using the fetch path. Only when there is no
local copy does the reducer send `ReportFetchFailure` and drop the task
without reporting it. With `MR_VERBOSE=1` the worker logs each fallback.

Without the fallback, `test-mr.sh` failed: in its crash test almost every
worker dies, every lost holder made its maps run again, and the test took
89 to 141 s against the script's 120 s limit (35 to 52 s on the basic
version).

**Each worker must start with an empty `MR_DATA_DIR`.** The fallback
trusts any `mr-X-Y` it finds, so a file left by an earlier job (other
inputs or another app) would be used silently. `test-mr.sh` removes
`mr-*` before every test.

`ReportFetchFailure` follows the event table of the 2.1 design doc:

| Report | Coordinator action |
|---|---|
| stale attempt, or the reduce task is done | nothing |
| current attempt, `Addr` empty or different from `mapTasks[MapID].addr` | the reduce task goes back to `idle` |
| current attempt, `Addr` equal to `mapTasks[MapID].addr` | also: every map task done at `Addr` goes back to `idle` with `addr` cleared, and the holder's `resets` grows by one |

An empty `Addr` never resets map tasks: a reset clears `task.addr` to `""`,
so an empty address would otherwise match every map task already reset.
After a reset `mapsDone < len(mapTasks)`, so `RequestTask` hands out maps
again before any reduce. The job is done when every reduce task is done,
even if some maps were reset in the meantime (for example, an old attempt
of the freed reduce task reported done): `Done()` returns true and
`RequestTask` answers `ExitTask`, so those maps never run again. Map tasks
count for `Done()` only when there are no reduce tasks. Map tasks still in progress on the lost holder are
left to the 10 s timeout. No worker is excluded. When the same worker's
maps are reset a second time, the coordinator always logs an error that
names it and points at the security group: a dead worker gets no new maps,
so it was alive but unreachable.

## Progress reports (2.3)

While a task runs, the worker reports its progress (0 to 1) with
`Coordinator.ReportTaskProgress(WorkerID, Type, TaskID, Attempt,
Progress)`. A goroutine started for each task sends the latest value every
`progressInterval` (1 s) and stops before the task's own report. `doMap` and
`doReduce` only record the value through a setter, so a report never slows
down the task, and the number of reports does not depend on the number of
keys.

| Task | Stages |
|---|---|
| map | 0 while `mapf` runs (a black box), 0.5 when it returns, 0.5 to 1 while the pairs are written to `mr-X-Y` |
| reduce | fetching `mr-X-Y` (0 to 1/3), sorting (2/3), reducing the keys (2/3 to 1) |

The coordinator stores the progress and the time of the report in the
task's current attempt. A report for another worker or attempt is stale and
ignored, and so is an invalid one: net/rpc does not recover from a panic in
a handler.

The 10 s timeout now counts from the last progress report, not from the
assignment. A slow but live worker is therefore not declared dead. The
consequence: a worker that is alive but stuck (its reporter keeps running
while the task makes no progress) no longer times out. Only speculative
execution recovers such a task.

## Speculative execution (2.3)

When a worker asks for work and there is no idle task and no late task, the
coordinator may give it a **backup**: a second attempt of a slow task,
running at the same time as the original.

**The rule.** The hard requirement is that, when no worker is slow or
fails, no task runs more than once. In `mrapps/jobcount.go` maps sleep 2 to
5 s by design, and one extra copy fails the job count test. So the rule
does not use a fixed progress rate: map progress stays 0 while `mapf` runs,
so every map would look stuck. Instead it compares a task with the
**completed** tasks of the same type. Each completion records how long the
winning attempt took, from assignment to report (count, sum, longest, per
type). A task in progress is a candidate only if:
- at least one task of its type has completed (otherwise there is nothing
  to compare with);
- it has run longer than `max(minSpeculateAfter, 2 × mean, longest)` of the
  completed durations;
- it has no backup yet;
- it runs on a worker other than the one asking, because a copy on the
  same worker would gain nothing.

Among the candidates the coordinator copies the one with the longest
estimated time left, LATE's `(1 − p) / (p / elapsed)`. A progress of 0
counts as the longest.

**Why `minSpeculateAfter` = 7 s.** Early in a job, the first tasks to
finish are the short ones. In the job count test, after the first ~2 s
maps, twice their mean is ~4 s and the longest ~2 s, so without a floor a
normal 4.5 s map would be copied and the test would fail intermittently.
5 s is borderline: a 5 s map plus RPC and `-race` overhead can exceed it.
7 s clears jobcount's 2 to 5 s spread with a 2 s margin, and stays well
under the 10 s timeout. Tasks shorter than that (wc maps, every reduce) are
never copied. The floor exists only to avoid copying normal tasks: since
the timeout counts from the last progress report, speculation is the only
remedy for a live but slow worker.

**The backup.** It has its own attempt number, worker and start time, and
it leaves the original attempt untouched.
- Progress reports are accepted from either attempt, matched on worker
  and attempt.
- A task is late only when both attempts have been silent for more than
  10 s. It is then reassigned as before, and the backup is dropped.
- The first report completes the task: for a map, its `addr` is the
  winner's; the backup is cleared, and the other attempt's later report
  changes nothing.
- A fetch-failure reset of a map clears its backup.
- A fetch failure from one attempt of a reduce task drops only that
  attempt: if the other one is still running, the task stays in progress
  with it.

**The cap.** At most `speculativeCap` (2) backups run at the same time,
over both phases. They are counted from the tasks themselves, so no
counter can drift.

**`MR_SPECULATE=0`** turns speculation off (read once by `newCoordinator`;
default on). It exists to compare with the 10 s timeout alone.

**Known limits.**
- **Every `RequestTask` scans all tasks.** Looking for an idle task, a late
  task and a speculative candidate, and counting the running backups
  (`backupsRunning`), each walks the task slices: O(M + R) per request.
  That is fine for this lab's 18 tasks. At scale it would need idle queues
  and counters updated on every transition. A backup counter alone would
  not change the complexity, and it could drift: a backup is cleared in
  five places (an idle task handed out, a timeout, a completion in
  `finish`, a reduce fetch failure, a map reset). That is why backups are
  counted from the tasks.
- **A straggler that won raises the threshold.** The durations come from
  the winning attempt only (`finish`). A straggler that was copied and lost
  never counts. One that won (it was never copied, or it finished before
  its copy) raises the longest duration, so later stragglers as slow as it
  are not copied. This is accepted: the rule never copies a normal task.

## Coordinator failure (2.2)

An unreachable coordinator may be restarting, so it no longer means "the
job is done". Workers and the exit survive an outage (below), and the
coordinator saves its state, so that a coordinator restarted with the same
command continues the job instead of starting it over.

**One retrying call.** Every RPC the worker needs goes through
`callRetry`: `RequestTask`, `ReportTask` and `ReportFetchFailure`.
- A connection error (a failed dial, a connection reset or closed in the
  middle of a call) is retried every 500 ms, until `coordinatorWait` (30 s)
  has passed since the first failure.
- An error returned by the handler itself (`rpc.ServerError`, for example
  "could not store mr-out-Y") is returned at once: the coordinator
  answered, and retrying would get the same answer.
- The reply is zeroed before every try, because net/rpc leaves fields of
  an earlier reply that the new one does not set.
- Progress reports are not retried: the next one comes a second later.

**The worker exits** normally only on `ExitTask`. If the coordinator
stays unreachable for `coordinatorWait`, on any call, the worker logs
`coordinator unreachable for 30 s, giving up` and exits. A report is
retried rather than dropped: reports are idempotent (the first one wins),
and a lost report would lose finished work. A report refused by the
handler is logged, and the task is left to the timeout, as before. With
`MR_VERBOSE=1` the worker logs when the coordinator becomes unreachable
(`... retrying for up to 30s`) and when it is reachable again.

**Reports for assignments the coordinator never made** are accepted
(first report wins, whatever the attempt). A restarted coordinator
receives them from workers of the previous one.

**Exit grace.** `main/mrcoordinator.go` exits about 1 s after `Done()`
returns true. A worker that misses `ExitTask` now waits up to 30 s before
giving up, instead of exiting at once. So `Done()` returns true only once
the job has been done for `exitGrace` (2 s), measured with `c.now` from the
first call that saw it done. Idle workers ask for work every 500 ms, so
they all get `ExitTask` before the coordinator exits. A worker still busy
with a task that is no longer needed (for example the losing attempt of a
speculative pair) finds no coordinator when it reports. It then retries
for 30 s and gives up.

### Saved state

**The rule: no attempt number and no state change reaches a worker before
it is on disk.** The state is in `mr-coordinator-state.json`, in the
coordinator's directory. Every handler that changes it calls `persist()`
before it replies:
- `RequestTask`, when it hands out a map or reduce task: a first
  assignment, a reassignment after a timeout, or a speculative backup. Each
  moves the attempt counter.
- `ReportTask`, when it completes a task (the first report). Duplicates
  change nothing and write nothing. For a reduce, `mr-out-Y` is stored
  first, then the state, then the reply.
- `ReportFetchFailure`, when it frees, drops or promotes an attempt of a
  reduce task, or resets maps.

Progress reports, `WaitTask` and `ExitTask` replies write nothing. A crash
between a write and its reply loses only the reply, and the worker retries
it.

| Saved | Not saved |
|---|---|
| `Version` (1), the input file names in order, `NReduce` | the input contents (`loadInputs` reads them again) |
| per task: `State` (0 idle, 1 in progress, 2 done: the `taskState` order), the attempt counter | the done counters (recomputed from the states) |
| in progress: the current attempt's worker and attempt number (`Run`) | start and last-report times, progress, backups |
| done map: `Addr` | the duration statistics, the workers table and `resets` |

There is no incarnation counter: every attempt number is saved before it
reaches a worker, so attempt numbers stay unique across restarts and
already tell an old assignment from a new one.

`persist()` writes a temporary file in the same directory, fsyncs it,
renames it over the state file, and fsyncs the directory. **It runs under
`c.mu`, an exception to the "no disk I/O under the lock" rule**: the file is
a few KB, written a few dozen times per job, and the lock keeps the order of
the writes equal to the order of the changes. On any error the coordinator
stops (`log.Fatalf`): going on would let a reply get ahead of the disk, and
a crashed coordinator is exactly what a restart recovers from.
`newCoordinator` leaves persistence off (empty path), so the unit tests
touch no disk unless they ask to; `MakeCoordinator` turns it on.

### Restart

`MakeCoordinator` loads the file after `loadInputs`, if it exists and
belongs to this job: same version, same input names, same `NReduce`.
- Done tasks stay done, with their `Addr`. A saved address may point to a
  worker that died during the outage; the fetch-failure path handles it,
  as before.
- A task in progress gets back its worker and attempt, started and last
  heard at the restart. If its worker is dead, the task is reissued after
  the 10 s timeout; if it is alive, its progress reports keep it.
- Idle tasks stay idle, and later attempts continue from the saved counter.
- It logs `coordinator: continuing the job from mr-coordinator-state.json:
  3/8 maps, 0/10 reduces done`.

A file that does not match or cannot be parsed is logged and ignored: the
job starts fresh, and the first write replaces it. Leftover temporary files
are removed. A restored run never feeds the speculation statistics, because
its start is the restart, not the real start. Neither does a report whose
attempt has no run.

**The file is removed when the job is over**, when `Done()` returns true,
after the exit grace, not when the last task completes. A crash during the
grace then restarts into "all done" instead of starting over. It is removed
at all because a later job in the same directory, with the same inputs,
would otherwise load a finished state and end at once without running
anything. After that nothing writes it again.

To restart a coordinator, run the same command again. To start a job over
on purpose, remove `mr-coordinator-state.json` first.

### Known limits

- **Host crashes.** The writes are fsynced (the file and the directory),
  but the job's other files are not: the workers' `mr-X-Y` and the
  coordinator's `mr-out-Y` are written with a rename only. After a power
  loss they may be missing even though the state says done.
- **Network partitions.** Calls to the coordinator dial without a timeout
  (`rpc.DialHTTP`); only fetches between workers have one (1 s). Across a
  partition, a call can block for the OS TCP timeout instead of the 30 s
  wait, and a coordinator that is alive but unreachable is treated like a
  dead one. Neither case is required by the assignment.

## Transport

`coordinatorAddr()` in `rpc.go` decides where the coordinator listens and
where workers dial, and both sides call it. If `MR_COORDINATOR` is set
(`host:port`), it is TCP at that address, so coordinator and workers can
run on different machines. If it is unset or empty, it is the UNIX socket
from `coordinatorSock()`, as in the basic part; `test-mr.sh` uses this mode.
It is an environment variable, not a flag, because `src/main` cannot change.

The worker also reads:

| Variable | Meaning | Default |
|---|---|---|
| `MR_WORKER_ADDR` | address the file server listens on; the worker advertises the address actually bound (`listener.Addr()`), never port 0 | `127.0.0.1:0` |
| `MR_DATA_DIR` | directory for this worker's `mr-X-Y` and `mr-out-Y` files; must be empty when the worker starts | `.` |
| `MR_SLOW` | a duration such as `20s`: in every task, the worker sleeps this long after `mapf` returns (map) or after the sort (reduce), while its progress reports go on. It makes the worker a live straggler, to demonstrate speculation (2.3). It is done in our worker, not in a plugin, because the plugins belong to the lab. An invalid value is logged and ignored | unset: no slowdown |

If `MR_COORDINATOR` names another machine (not loopback, not `localhost`)
and the advertised address is loopback or unspecified (`0.0.0.0`, `::`),
the worker refuses to start: reducers on other machines could not reach it.

`MR_VERBOSE=1` makes the coordinator log every task assignment (with
"reassigned after timeout" when it is), every fetch failure and every map
reset. Without it nothing extra is printed, except the second-reset error.

## Decisions

| Decision | Choice | Why |
|---|---|---|
| Number of RPCs | two: request and report | easier to read; a report does not depend on asking for more work |
| No task available | reply `WaitTask`; the worker sleeps and asks again | blocking the handler with `sync.Cond` would need a timer anyway (a condition variable is not woken by a timeout) |
| Detecting late tasks | lazily, inside `RequestTask` | a late task can only be re-assigned to a worker that asks; a background goroutine would add concurrency without benefit |
| Shared state | one `sync.Mutex` for the whole coordinator, `Done` included | all operations are short; no waiting while holding the lock |
| Zero value of `TaskType` | `WaitTask` | net/rpc replies start zeroed: an unset reply must mean "wait", not "run map task 0" |
| Duplicate or late reports | the first report completes the task, whatever its attempt number; later ones are ignored | map and reduce are deterministic and output is renamed atomically, so every attempt produces the same bytes |
| Attempt number | sent with every task and in every report | it tells apart the attempts of a task: stale progress reports and fetch failures are recognised by it, a backup has its own (2.3), and it is persisted, so numbers stay unique across restarts (2.2) |
| Progress counters | `mapsDone`, `reducesDone` | O(1) `Done` and phase checks; invariant: incremented exactly once per task, guarded by the `done` check |
| Testability | the clock is a field (`c.now`, `time.Now` in production) and `pickTask(tasks, stats, now, worker)` takes the time as a parameter; `newCoordinator` builds the state without starting the RPC server | unit tests can simulate 10 s passing without sleeping, and create many coordinators in one process |

## Worker: map side

| Decision | Choice | Why |
|---|---|---|
| Intermediate format | one JSON object per `KeyValue`, `mr-X-Y` per map task X and reduce task Y | suggested by the lab; readable when debugging |
| Empty buckets | always create all `NReduce` files | a reduce task can treat a missing file as an error, not as "no keys" |
| Atomic writes | temporary file in the same directory, then `os.Rename` | a rename within one directory is atomic and replaces the old file: readers see the old version or the new one, never a partial one |
| Temporary file names | `mr-tmp-<random>` | never match `mr-X-Y` or `mr-out*`; `test-mr.sh` reads every `mr-out*` file, so a leftover named `mr-out-0.tmp...` from a crashed worker would corrupt its check |
| `fsync` before rename | not done | the failures we handle are process crashes, and the OS keeps written data after a process dies; `fsync` protects against machine crashes (relevant for the coordinator's state in 2.2) |
| Output directory | a `dir` parameter (`MR_DATA_DIR`, default `"."`, in production) | unit tests write into a temporary directory; each worker can keep its files in its own directory |
| Reporting | `doMap` and `doReduce` never report; the caller reports only if it returned `nil` | a failed task is simply not reported, and the coordinator re-assigns it after the timeout |

## Assumptions the worker must respect

- A worker that receives `WaitTask` keeps asking: it does not exit or block.
  Lazy timeout detection depends on it.
- A worker reports a task only after the last output file is renamed.

## Advanced parts

Where each part is described above:

- **2.1, distribution and worker failures:**
  [Fetching and worker failures](#fetching-and-worker-failures) and
  [Transport](#transport).
- **2.2, coordinator failure:**
  [Coordinator failure (2.2)](#coordinator-failure-22). `TaskType` and the
  task states are `iota` constants, saved as numbers in the state file, so
  their order must not change.
- **2.3, stragglers:** [Progress reports (2.3)](#progress-reports-23) and
  [Speculative execution (2.3)](#speculative-execution-23).

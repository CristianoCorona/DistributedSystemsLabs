# Lab 2 — MapReduce

A MapReduce system in Go: one coordinator hands out map and reduce tasks
over RPC, and one or more workers run them. A task is re-assigned when its
worker stays silent for 10 seconds. The advanced parts are implemented too:
coordinator and workers on separate machines with worker-failure recovery
(2.1), coordinator restart from saved state (2.2), and speculative
execution of slow tasks (2.3).

Based on the MIT 6.5840 (2023) lab skeleton. Our code lives in
`src/mr/` (`coordinator.go`, `worker.go`, `rpc.go`, `state.go`); the files
in `src/main/` are unchanged, except for the added `test-mr-restart.sh`
(Joon's 2.2 test).

Assignment text: [`docs/assignment.md`](docs/assignment.md).
Design decisions and their rationale: [`docs/design.md`](docs/design.md).

## Build and run

All commands run from `src/main`.

```bash
go build -race -buildmode=plugin ../mrapps/wc.go   # rebuild after any change in src/mr
rm -f mr-*                                         # MR_DATA_DIR (here src/main) must hold no mr-X-Y from an earlier run
go run -race mrcoordinator.go pg-*.txt             # terminal 1
go run -race mrworker.go wc.so                     # terminals 2, 3, ...
cat mr-out-* | sort | more
```

The plugin and the program must be built with the same flags
(both with `-race` or both without).

To run over TCP (for example, with the coordinator on another machine), set
`MR_COORDINATOR` to the coordinator's `host:port` in every terminal. The
coordinator listens there and the workers dial it:

```bash
export MR_COORDINATOR=127.0.0.1:7777               # in every terminal
go run -race mrcoordinator.go pg-*.txt             # terminal 1
go run -race mrworker.go wc.so                     # terminals 2, 3, ...
```

If `MR_COORDINATOR` is unset, everything uses the local UNIX socket, as above.

Workers do not need the input files or a shared directory: the coordinator
sends each map task its input, and reducers fetch intermediate files from
the worker that wrote them. Two more variables configure a worker:

- `MR_WORKER_ADDR`: where it serves its files (default `127.0.0.1:0`, any
  free port). With the coordinator on another machine, use this machine's
  private IP, for example `10.0.0.12:7001`; a loopback or `0.0.0.0`
  address is refused.
- `MR_DATA_DIR`: where it keeps its `mr-X-Y` and `mr-out-Y` files
  (default `.`). It must be empty when the worker starts: a reducer that
  cannot fetch a file falls back to its own copy, if it has one.

For example, two workers on one machine with separate directories:

```bash
export MR_COORDINATOR=127.0.0.1:7777
MR_DATA_DIR=/tmp/w1 go run -race mrworker.go wc.so   # terminal 2
MR_DATA_DIR=/tmp/w2 go run -race mrworker.go wc.so   # terminal 3
```

Each reducer sends its `mr-out-Y` to the coordinator with its report, so the
job's whole output ends up in the coordinator's directory: on AWS, check it
on the coordinator's machine only (`cat mr-out-* | sort`). Workers keep a
copy in their `MR_DATA_DIR`. Set `MR_VERBOSE=1` for the coordinator to log
assignments, fetch failures and map resets.

## Restarting the coordinator (2.2)

The coordinator saves its state in `mr-coordinator-state.json`, in its
directory. If it dies, **restart it with the same command, from the same
directory**: it continues the job from the saved state (it logs `continuing
the job ...`), while the workers keep retrying for up to 30 s. The state file
is `./mr-coordinator-state.json`, so a coordinator started from another
directory does not find it and starts the job over. When the job is over, the file is
removed. To start a job over on purpose, remove `mr-coordinator-state.json`
before starting the coordinator.

```bash
(cd src/main && bash test-mr-restart.sh)   # kills and restarts the coordinator in three jobs
```

## Demonstrating speculation (2.3)

Run wc with three workers, one of them slowed down by `MR_SLOW`: in every
task, it sleeps 20 s while it keeps reporting progress, so it looks alive
but slow. Run it twice from `src/main`, after building `wc.so` as above:
first with `MR_SPECULATE=0` (the 10 s timeout alone), then with the default.

```bash
rm -f mr-*
MR_SPECULATE=0 MR_VERBOSE=1 go run -race mrcoordinator.go pg-*.txt  # terminal 1; without MR_SPECULATE=0 the second time
go run -race mrworker.go wc.so                                       # terminal 2
go run -race mrworker.go wc.so                                       # terminal 3
MR_SLOW=20s go run -race mrworker.go wc.so                           # terminal 4: the straggler
cat mr-out-* | sort | more
```

- **With `MR_SPECULATE=0`** there is no "(speculative copy)" line. The
  slow worker never times out, because it keeps reporting, so the job
  waits for it: 20 s for each task it holds, about 45 s in our run (a
  map, then a reduce).
- **With the default**, about 7 s after the slow worker gets a task, the
  coordinator logs `... attempt 2 -> worker <another> (speculative copy)`.
  The copy finishes first, and the job ends in about 15 s (14 s in our
  run).

The output is the same in both runs.

## Tests

From `lab02/`:

```bash
(cd src && go test -race ./mr/)          # unit tests (coordinator and worker)
(cd src/main && bash test-mr.sh)         # end-to-end tests from the lab
```

Test strategy, covered properties and mutation check:
[`docs/testing.md`](docs/testing.md).

## Requirements

| Requirement | Status | Verified by |
|---|---|---|
| Map tasks before reduce tasks; reduce tasks wait for all maps | done | unit tests |
| Re-assign a task whose worker is silent for 10 s | done | unit tests, `test-mr.sh` crash test |
| Each task runs once when no worker fails | done | unit tests, `test-mr.sh` job count test |
| Map and reduce tasks run in parallel | done | `test-mr.sh` parallelism tests |
| Worker: map tasks, `mr-X-Y` intermediate files | done | unit tests |
| Worker: reduce tasks, `mr-out-X` output in `%v %v` format | done | unit tests, `test-mr.sh` wc and indexer tests |
| Atomic output (temp file + rename) | done | unit tests |
| Workers exit when the job is done | done (`ExitTask`; an unreachable coordinator is retried for 30 s before the worker gives up) | unit tests (coordinator side), `test-mr.sh` early exit test |
| `test-mr.sh` passes | done (`test-mr-many.sh 10`: 10 of 10, 2026-12-01, on the integrated code (2.1, 2.2, 2.3)) | see `docs/testing.md` |
| 2.1: coordinator and workers on separate machines, over RPC (TCP with `MR_COORDINATOR`) | done | TCP runs on one machine; AWS rehearsal, 3 instances, 2026-12-01 (normal run, output identical to `mrsequential`) |
| 2.1: intermediate files stay on their worker; reducers fetch them over RPC | done | unit tests, `test-mr.sh`, TCP runs with separate `MR_DATA_DIR`s |
| 2.1: final `mr-out-X` files are sent to the coordinator | done | unit tests, TCP run (all output in the coordinator's directory) |
| 2.1: a worker that dies after its maps: the lost maps are re-executed | done | unit tests, `test-mr.sh` crash test, TCP run with `kill -9`, AWS rehearsal, 3 instances, 2026-12-01 (killed worker, output identical to `mrsequential`) |
| 2.2: workers survive a coordinator outage (retry for 30 s) and exit only on `ExitTask` | done | unit tests, TCP run with `kill -9`, `test-mr-restart.sh` |
| 2.2: a restarted coordinator continues the job from its saved state | done | unit tests, `test-mr-restart.sh` (5 of 5), AWS rehearsal, 3 instances, 2026-12-01 (coordinator killed and restarted, output identical to `mrsequential`) |
| 2.3: workers report their progress periodically (every second) | done | unit tests, TCP run counted with `strace` |
| 2.3: the coordinator copies slow tasks onto idle workers (backup attempts, LATE) | done | unit tests, `MR_SLOW` demo (14 s with speculation, 44 s without), AWS rehearsal, 3 instances, 2026-12-01 (`MR_SLOW` straggler: 12 s with speculation, 44 s without; output identical to `mrsequential`) |
| 2.3: no task runs more than once when no worker is slow or fails | done | unit tests, `test-mr.sh` job count test with speculation on |

## Known limitations

- A task whose worker died is re-assigned only when another worker asks
  for work (see `docs/design.md`); if every worker is dead, the job stops.

More limits are listed under "Known limits" in `docs/design.md`, in the
coordinator failure (2.2) and speculative execution (2.3) sections.
#!/usr/bin/env bash

#
# Tests for part 2.2 (coordinator failure): the coordinator is killed with
# kill -9 in the middle of a job and started again with the same command.
# Each test checks that
#   - the workers do not exit while the coordinator is down,
#   - the restarted coordinator continues from its saved state,
#   - the job's output is correct, and
#   - every worker finally exits normally (status 0) after ExitTask.
#
# Run from src/main:   bash test-mr-restart.sh
# Like test-mr.sh, it uses the coordinator's UNIX socket, so do not run it
# at the same time as test-mr.sh.
#

# comment this out to run without the race detector.
RACE=-race

OUTAGE=2         # seconds the coordinator stays down, at least

# workers log "coordinator unreachable (...), retrying for up to 30s" only
# with MR_VERBOSE=1; the outage check below looks for "retrying".
export MR_VERBOSE=1
unset MR_COORDINATOR # the UNIX socket, as in test-mr.sh
LIMIT=120        # seconds after which any process is killed (a hang)

# everything runs in its own directory, as in test-mr.sh.
rm -rf mr-restart-tmp
mkdir mr-restart-tmp || exit 1
cd mr-restart-tmp || exit 1

# build everything; the paths are relative to mr-restart-tmp, as in test-mr.sh.
(cd ../../mrapps && go build $RACE -buildmode=plugin wc.go) || exit 1
(cd ../../mrapps && go build $RACE -buildmode=plugin jobcount.go) || exit 1
(cd .. && go build $RACE mrcoordinator.go) || exit 1
(cd .. && go build $RACE mrworker.go) || exit 1
(cd .. && go build $RACE mrsequential.go) || exit 1

# stop every process this script started, whatever happens.
trap 'kill -9 $(jobs -p) 2>/dev/null' EXIT

failed_any=0

# the correct word-count output, from the sequential implementation.
../mrsequential ../../mrapps/wc.so ../pg*txt || exit 1
sort mr-out-0 > correct-wc.txt
rm -f mr-out*

# progress prints "<maps done> <reduces done>" from the coordinator's state
# file, or nothing if there is no state file (yet, or any more).
progress() {
  [ -f mr-coordinator-state.json ] || return
  awk '/"Maps"/    { sec = "m" }
       /"Reduces"/ { sec = "r" }
       /"State"/   { if ($2 + 0 == 2) { if (sec == "m") m++; else r++ } }
       END         { print m + 0, r + 0 }' mr-coordinator-state.json
}

# wait_until waits (at most 60 s) until the condition $1, a test on the
# variables m (maps done) and r (reduces done), holds in the state file.
wait_until() {
  for i in $(seq 3000); do
    read -r m r <<< "$(progress)"
    if [ -n "$m" ] && eval "$1"; then
      return 0
    fi
    sleep 0.02
  done
  return 1
}

# run_test NAME PLUGIN WORKERS CONDITION
# starts a coordinator and WORKERS workers running PLUGIN, kills the
# coordinator as soon as CONDITION holds, checks the workers survive the
# outage, restarts the coordinator, and waits for the job to finish.
# Afterwards, the job's output is in mr-out-*.
run_test() {
  name=$1; plugin=$2; nworkers=$3; condition=$4
  echo "*** Starting $name."
  failed=0
  rm -f mr-* worker-* coordinator-*.log # leftovers of the previous test

  # Not wrapped in timeout: $! must be the coordinator itself, because
  # kill -9 on a timeout wrapper would leave the coordinator running.
  ../mrcoordinator ../pg*txt > coordinator-1.log 2>&1 &
  coord=$!
  sleep 1 # give the coordinator time to create its socket

  for w in $(seq $nworkers); do
    (timeout $LIMIT ../mrworker ../../mrapps/$plugin > worker-$w.log 2>&1
     echo $? > worker-status-$w) &
  done

  if ! wait_until "$condition"; then
    echo "--- the job never reached the moment to kill the coordinator ($condition)"
    failed=1
  fi
  read -r m r <<< "$(progress)"
  kill -9 $coord 2>/dev/null
  wait $coord 2>/dev/null
  echo "    coordinator killed with $m of 8 maps and $r of 10 reduces done"

  # Keep the coordinator down until every worker has tried to reach it, so
  # each worker really meets the outage (a busy worker only calls the
  # coordinator when its task is done). A worker that noticed logs
  # "retrying"; a worker that exited has written its worker-status file.
  sleep $OUTAGE
  for i in $(seq 300); do
    noticed=$(grep -l "retrying" worker-*.log 2>/dev/null | wc -l)
    exited=$(ls worker-status-* 2>/dev/null | wc -l)
    if [ $((noticed + exited)) -ge "$nworkers" ]; then
      break
    fi
    sleep 0.1
  done
  if [ "$exited" -ne 0 ]; then
    echo "--- $exited of $nworkers workers exited while the coordinator was down"
    failed=1
  fi
  if [ "$noticed" -ne "$nworkers" ]; then
    echo "--- only $noticed of $nworkers workers kept retrying during the outage"
    failed=1
  fi

  timeout $LIMIT ../mrcoordinator ../pg*txt > coordinator-2.log 2>&1
  if ! grep -q "continuing the job" coordinator-2.log; then
    echo "--- the restarted coordinator did not continue from the saved state"
    failed=1
  fi
  sleep 2 # let the workers notice ExitTask and finish

  for w in $(seq $nworkers); do
    status=$(cat worker-status-$w 2>/dev/null || echo "none (still running)")
    if [ "$status" != "0" ]; then
      echo "--- worker $w exit status: $status (want 0)"
      failed=1
    fi
  done
  if [ -f mr-coordinator-state.json ]; then
    echo "--- the state file was not removed at the end of the job"
    failed=1
  fi
}

# finish_test NAME prints the test's result.
finish_test() {
  if [ "$failed" -eq 0 ]; then
    echo "--- $1: PASS"
  else
    echo "--- $1: FAIL"
    failed_any=1
  fi
}

#########################################################
# the coordinator dies in the map phase; the output must
# still be the correct word count.

run_test "restart in map phase test" wc.so 2 '[ "$m" -ge 1 ] && [ "$m" -lt 8 ]'
if ! sort mr-out* | cmp -s - correct-wc.txt; then
  echo "--- output is not the same as correct-wc.txt"
  failed=1
fi
finish_test "restart in map phase test"

#########################################################
# the coordinator dies in the reduce phase (every map done,
# some reduces done); the output must be correct.

run_test "restart in reduce phase test" wc.so 1 '[ "$m" -eq 8 ] && [ "$r" -ge 1 ] && [ "$r" -lt 10 ]'
if ! sort mr-out* | cmp -s - correct-wc.txt; then
  echo "--- output is not the same as correct-wc.txt"
  failed=1
fi
finish_test "restart in reduce phase test"

#########################################################
# the restarted coordinator continues the job instead of
# starting over: with jobcount, whose output is the number
# of times Map ran, no map task may run twice. The workers
# still running a task when the coordinator died report it
# to the new coordinator.

run_test "continue instead of restart test" jobcount.so 3 '[ "$m" -ge 2 ] && [ "$m" -lt 8 ]'
NT=$(cat mr-out* | awk '{print $2}')
if [ "$NT" != "8" ]; then
  echo "--- map tasks ran $NT times, want 8 (some ran again after the restart)"
  failed=1
fi
finish_test "continue instead of restart test"

#########################################################
if [ "$failed_any" -eq 0 ]; then
  echo '*** PASSED ALL RESTART TESTS'
else
  echo '*** FAILED SOME RESTART TESTS'
  exit 1
fi

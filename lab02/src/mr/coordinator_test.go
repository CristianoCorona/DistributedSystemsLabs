package mr

//
// Unit tests for the coordinator's scheduling logic.
//
// They never start the RPC server and never sleep: they build the state with
// newCoordinator, replace the coordinator's clock (c.now) with a fixed time,
// and call the RPC handlers RequestTask and ReportTask directly as plain methods.
//
// Run with:  go test -race ./mr/
//

import (
	"bytes"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// t0 is an arbitrary fixed "now" used as the starting time of every test.
var t0 = time.Unix(1_000_000, 0)

// request asks c for a task at time now, exactly like a worker would, but
// without RPC. It sets the coordinator's clock to now first, so the timeout
// logic sees that time. It returns the reply by value for easy checking.
func request(t *testing.T, c *Coordinator, now time.Time) RequestTaskReply {
	t.Helper()
	c.now = func() time.Time { return now }
	reply := RequestTaskReply{} // zero-allocated, as net/rpc requires
	if err := c.RequestTask(&RequestTaskArgs{}, &reply); err != nil {
		t.Fatalf("RequestTask returned error: %v", err)
	}
	return reply
}

// report tells c that a task finished, and fails the test if the coordinator
// returns an error. A reduce report makes c write mr-out-Y, so c gets a
// temporary output directory if it still has the production one.
func report(t *testing.T, c *Coordinator, typ TaskType, id, attempt int) {
	t.Helper() // on failure, report the caller's line, not this one
	if c.outDir == "." {
		c.outDir = t.TempDir() // unit tests never write into the package directory
	}
	args := ReportTaskArgs{Type: typ, TaskID: id, Attempt: attempt}
	if err := c.ReportTask(&args, &ReportTaskReply{}); err != nil {
		t.Fatalf("ReportTask(%+v) returned error: %v", args, err)
	}
}

// TestZeroReplyMeansWait documents a design choice: a reply whose Type is
// never set must make the worker wait, not run map task 0.
func TestZeroReplyMeansWait(t *testing.T) {
	if (RequestTaskReply{}).Type != WaitTask {
		t.Fatal("the zero value of TaskType must be WaitTask")
	}
}

// TestMapsAreAssignedFirst checks that map tasks are handed out in order,
// with the fields a map worker needs, and that once all maps are running
// the next worker is told to wait (reduce tasks must not start yet).
func TestMapsAreAssignedFirst(t *testing.T) {
	c := newCoordinator([]string{"a.txt", "b.txt"}, 3)

	r := request(t, c, t0)
	if r.Type != MapTask || r.TaskID != 0 || r.FileName != "a.txt" || r.Attempt != 1 || r.NReduce != 3 {
		t.Fatalf("first request: got %+v", r)
	}

	r = request(t, c, t0)
	if r.Type != MapTask || r.TaskID != 1 || r.FileName != "b.txt" {
		t.Fatalf("second request: got %+v", r)
	}

	// Both maps are in progress and not late: no reduce task may start.
	r = request(t, c, t0)
	if r.Type != WaitTask {
		t.Fatalf("third request: want WaitTask, got %+v", r)
	}
}

// TestTimeoutReassignsTask checks the 10-second rule, including its boundary:
// exactly taskTimeout is not late yet, one nanosecond more is.
func TestTimeoutReassignsTask(t *testing.T) {
	c := newCoordinator([]string{"a.txt"}, 1)
	request(t, c, t0) // map 0 assigned at t0 (attempt 1)

	tests := []struct {
		name    string
		elapsed time.Duration // time since the assignment
		want    TaskType
	}{
		{"just assigned", 0, WaitTask},
		{"exactly at the timeout", taskTimeout, WaitTask},
		{"just after the timeout", taskTimeout + time.Nanosecond, MapTask},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := request(t, c, t0.Add(tc.elapsed))
			if r.Type != tc.want {
				t.Fatalf("after %v: want type %v, got %+v", tc.elapsed, tc.want, r)
			}
			if r.Type == MapTask && (r.TaskID != 0 || r.Attempt != 2) {
				t.Fatalf("re-assignment: want map 0 attempt 2, got %+v", r)
			}
		})
	}
}

// TestReassignedTaskRestartsTimer checks that a re-assigned task gets a fresh
// deadline: right after the re-assignment it is not late again.
func TestReassignedTaskRestartsTimer(t *testing.T) {
	c := newCoordinator([]string{"a.txt"}, 1)
	request(t, c, t0)                             // attempt 1 at t0
	late := t0.Add(taskTimeout + time.Second)     // attempt 1 is now late
	if r := request(t, c, late); r.Attempt != 2 { // attempt 2 starts at `late`
		t.Fatalf("want attempt 2, got %+v", r)
	}
	if r := request(t, c, late.Add(time.Second)); r.Type != WaitTask {
		t.Fatalf("attempt 2 is only 1s old: want WaitTask, got %+v", r)
	}
}

// TestReportCountsEachTaskOnce checks the rules for completion reports: the
// first report completes the task, whatever its attempt number, and later
// reports for the same task do not change the counters.
func TestReportCountsEachTaskOnce(t *testing.T) {
	c := newCoordinator([]string{"a.txt", "b.txt"}, 1)
	request(t, c, t0)                              // map 0, attempt 1
	request(t, c, t0)                              // map 1, attempt 1
	request(t, c, t0.Add(taskTimeout+time.Second)) // map 0 re-assigned, attempt 2

	report(t, c, MapTask, 0, 1) // the slow attempt 1 finishes first: accepted
	if c.mapsDone != 1 {
		t.Fatalf("after first report: mapsDone = %d, want 1", c.mapsDone)
	}

	report(t, c, MapTask, 0, 2) // attempt 2 finishes too: duplicate, ignored
	report(t, c, MapTask, 0, 1) // a repeated report: ignored as well
	if c.mapsDone != 1 {
		t.Fatalf("after duplicate reports: mapsDone = %d, want 1", c.mapsDone)
	}

	// Map 1 is still running, so the map phase is not over.
	if r := request(t, c, t0.Add(taskTimeout+2*time.Second)); r.Type == ReduceTask {
		t.Fatalf("reduce started while map 1 is still running: got %+v", r)
	}
}

// TestReportIgnoresInvalidArgs checks that malformed reports are ignored and
// do not touch the state. (ReportTask answers them without an error: the
// worker has nothing useful to do with one.)
func TestReportIgnoresInvalidArgs(t *testing.T) {
	tests := []struct {
		name string
		args ReportTaskArgs
	}{
		{"wait is not a reportable type", ReportTaskArgs{Type: WaitTask, TaskID: 0}},
		{"exit is not a reportable type", ReportTaskArgs{Type: ExitTask, TaskID: 0}},
		{"negative task ID", ReportTaskArgs{Type: MapTask, TaskID: -1}},
		{"map ID too large", ReportTaskArgs{Type: MapTask, TaskID: 2}},
		{"reduce ID too large", ReportTaskArgs{Type: ReduceTask, TaskID: 3}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := newCoordinator([]string{"a.txt", "b.txt"}, 3)
			if err := c.ReportTask(&tc.args, &ReportTaskReply{}); err != nil {
				t.Fatalf("ReportTask(%+v): want it ignored, got error %v", tc.args, err)
			}
			if c.mapsDone != 0 || c.reducesDone != 0 {
				t.Fatalf("state changed: mapsDone=%d reducesDone=%d", c.mapsDone, c.reducesDone)
			}
		})
	}
}

// TestFullJobSequence walks one job from start to finish, one task at a time,
// and checks the phase changes: maps, then reduces, then exit.
func TestFullJobSequence(t *testing.T) {
	c := newCoordinator([]string{"a.txt", "b.txt"}, 2)

	// Map phase.
	for i := 0; i < 2; i++ {
		r := request(t, c, t0)
		if r.Type != MapTask {
			t.Fatalf("map phase, request %d: got %+v", i, r)
		}
		report(t, c, MapTask, r.TaskID, r.Attempt)
	}

	// Reduce phase: reduce tasks need NMap to find their input files.
	for i := 0; i < 2; i++ {
		if c.Done() {
			t.Fatalf("Done() is true with %d reduce tasks left", 2-i)
		}
		r := request(t, c, t0)
		if r.Type != ReduceTask || r.TaskID != i || r.NMap != 2 {
			t.Fatalf("reduce phase, request %d: got %+v", i, r)
		}
		report(t, c, ReduceTask, r.TaskID, r.Attempt)
	}

	// Job finished.
	if !doneAfterGrace(c) {
		t.Fatal("Done() is false after all tasks completed")
	}
	if r := request(t, c, t0); r.Type != ExitTask {
		t.Fatalf("after the job: want ExitTask, got %+v", r)
	}
}

// TestDoneWithNoReduceTasks checks the corner case nReduce == 0: the job is
// not finished while map tasks are still pending.
func TestDoneWithNoReduceTasks(t *testing.T) {
	c := newCoordinator([]string{"a.txt"}, 0)
	if c.Done() {
		t.Fatal("Done() is true before the only map task ran")
	}
}

// TestConcurrentWorkersRunEachTaskOnce simulates many workers calling the RPC
// handlers at the same time (run it with -race). Without timeouts, every task
// must be assigned exactly once: this is the same property that test-mr.sh
// checks in its "job count" test.
func TestConcurrentWorkersRunEachTaskOnce(t *testing.T) {
	const nMap, nReduce, nWorkers = 20, 10, 8
	files := make([]string, nMap)
	for i := range files {
		files[i] = "input"
	}
	c := newCoordinator(files, nReduce) // uses the real clock, time.Now
	c.outDir = t.TempDir()              // reduce reports write mr-out-Y here

	var mu sync.Mutex        // protects runs, which the workers share
	runs := map[[2]int]int{} // key: {task type, task ID}; value: times assigned
	var wg sync.WaitGroup
	deadline := time.Now().Add(30 * time.Second) // a job that never ends fails the test instead of hanging it

	for w := 0; w < nWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if time.Now().After(deadline) {
					t.Errorf("worker still running after 30 s: the job never finished")
					return // t.Errorf, not t.Fatal: this is not the test's goroutine
				}
				reply := RequestTaskReply{}
				c.RequestTask(&RequestTaskArgs{}, &reply) // real handler, real clock
				switch reply.Type {
				case ExitTask:
					return
				case WaitTask:
					time.Sleep(time.Millisecond)
					continue
				}
				mu.Lock()
				runs[[2]int{int(reply.Type), reply.TaskID}]++
				mu.Unlock()
				args := ReportTaskArgs{Type: reply.Type, TaskID: reply.TaskID, Attempt: reply.Attempt}
				c.ReportTask(&args, &ReportTaskReply{})
			}
		}()
	}
	wg.Wait()

	if !doneAfterGrace(c) {
		t.Fatal("all workers exited but Done() is false")
	}
	if len(runs) != nMap+nReduce {
		t.Fatalf("%d distinct tasks ran, want %d", len(runs), nMap+nReduce)
	}
	for key, n := range runs {
		if n != 1 {
			t.Errorf("task %v was assigned %d times, want 1", key, n)
		}
	}
}

// requestAs is like request, but sends args, so the coordinator sees which
// worker is asking and at what address.
func requestAs(t *testing.T, c *Coordinator, now time.Time, args RequestTaskArgs) RequestTaskReply {
	t.Helper()
	c.now = func() time.Time { return now }
	reply := RequestTaskReply{}
	if err := c.RequestTask(&args, &reply); err != nil {
		t.Fatalf("RequestTask returned error: %v", err)
	}
	return reply
}

// TestRequestTaskRecordsWorker: every RequestTask fills the workers table with
// the sender's address, and a later request updates it. An empty WorkerID is
// not recorded.
func TestRequestTaskRecordsWorker(t *testing.T) {
	c := newCoordinator([]string{"a"}, 1)

	requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w1", Addr: "h1:1"})
	requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w1", Addr: "h1:2"}) // gets WaitTask, still recorded
	request(t, c, t0)                                                  // no WorkerID

	want := map[string]workerInfo{"w1": {addr: "h1:2", resets: 0}}
	if len(c.workers) != len(want) || c.workers["w1"] != want["w1"] {
		t.Fatalf("workers = %+v, want %+v", c.workers, want)
	}
}

// TestAssignmentRecordsWorker: handing out a task records who runs the attempt
// and when; a reassignment after the timeout replaces both.
func TestAssignmentRecordsWorker(t *testing.T) {
	c := newCoordinator([]string{"a"}, 1)

	requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w1"})
	if got, want := c.mapTasks[0].current, (run{worker: "w1", attempt: 1, startTime: t0, lastReportTime: t0}); got != want {
		t.Fatalf("after first assignment current = %+v, want %+v", got, want)
	}

	late := t0.Add(taskTimeout + time.Second)
	requestAs(t, c, late, RequestTaskArgs{WorkerID: "w2"})
	if got, want := c.mapTasks[0].current, (run{worker: "w2", attempt: 2, startTime: late, lastReportTime: late}); got != want {
		t.Fatalf("after reassignment current = %+v, want %+v", got, want)
	}
}

// TestMapReportRecordsAddr: the first map report sets task.addr to the
// address sent in that report; a later report for the same task does not
// change it.
func TestMapReportRecordsAddr(t *testing.T) {
	c := newCoordinator([]string{"a"}, 1)

	requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w1"})
	late := t0.Add(taskTimeout + time.Second)
	requestAs(t, c, late, RequestTaskArgs{WorkerID: "w2"}) // second attempt

	// w2 reports first, w1 late. The addresses come only from the reports.
	for _, r := range []struct{ worker, addr string }{{"w2", "h2:1"}, {"w1", "h1:1"}} {
		args := ReportTaskArgs{WorkerID: r.worker, Addr: r.addr, Type: MapTask, TaskID: 0}
		if err := c.ReportTask(&args, &ReportTaskReply{}); err != nil {
			t.Fatalf("ReportTask returned error: %v", err)
		}
	}
	if got := c.mapTasks[0].addr; got != "h2:1" {
		t.Fatalf("addr = %q, want %q (the first reporter)", got, "h2:1")
	}
}

// fetchFailure sends a ReportFetchFailure to c, as a reducer would.
func fetchFailure(t *testing.T, c *Coordinator, reduceID, attempt, mapID int, addr string) {
	t.Helper()
	args := ReportFetchFailureArgs{WorkerID: "reducer", ReduceID: reduceID, Attempt: attempt, MapID: mapID, Addr: addr}
	if err := c.ReportFetchFailure(&args, &ReportFetchFailureReply{}); err != nil {
		t.Fatalf("ReportFetchFailure(%+v) returned error: %v", args, err)
	}
}

// reducePhase builds a coordinator whose map task x was run and reported by
// worker "w-"+holders[x] at address holders[x], so the job is in the reduce
// phase. Reduce task 0 is then handed out (attempt 1).
func reducePhase(t *testing.T, holders []string, nReduce int) *Coordinator {
	t.Helper()
	c := newCoordinator(make([]string, len(holders)), nReduce)
	for x, addr := range holders {
		requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w-" + addr, Addr: addr}) // gets map x
		args := ReportTaskArgs{WorkerID: "w-" + addr, Addr: addr, Type: MapTask, TaskID: x, Attempt: 1}
		if err := c.ReportTask(&args, &ReportTaskReply{}); err != nil {
			t.Fatal(err)
		}
	}
	if r := request(t, c, t0); r.Type != ReduceTask || r.TaskID != 0 || r.Attempt != 1 {
		t.Fatalf("want reduce 0 attempt 1, got %v %d attempt %d", r.Type, r.TaskID, r.Attempt)
	}
	return c
}

// checkAddrInvariants checks invariants 1 and 5 of the 2.1 design doc: a
// done map task's addr names the worker that reported it (here, a non-empty
// address of a worker the coordinator knows), and a map task that is not
// done has an empty addr.
func checkAddrInvariants(t *testing.T, c *Coordinator) {
	t.Helper()
	known := map[string]bool{}
	for _, w := range c.workers {
		known[w.addr] = true
	}
	for x, m := range c.mapTasks {
		if m.state == done && (m.addr == "" || !known[m.addr]) {
			t.Errorf("invariant 1: done map %d has addr %q, not a reporter's", x, m.addr)
		}
		if m.state != done && m.addr != "" {
			t.Errorf("invariant 5: map %d is not done but has addr %q", x, m.addr)
		}
	}
}

// TestFetchFailureResetsHolderMaps: a current reduce attempt that cannot
// fetch from the holder frees its reduce task and resets every map done at
// that address (and only those); maps are then handed out again first.
func TestFetchFailureResetsHolderMaps(t *testing.T) {
	c := reducePhase(t, []string{"h1:1", "h1:1", "h2:1"}, 2)

	fetchFailure(t, c, 0, 1, 0, "h1:1")

	if s := c.reduceTasks[0].state; s != idle {
		t.Errorf("reduce 0 state = %v, want idle", s)
	}
	for x, want := range []taskState{idle, idle, done} {
		if s := c.mapTasks[x].state; s != want {
			t.Errorf("map %d state = %v, want %v", x, s, want)
		}
	}
	if c.mapsDone != 1 {
		t.Errorf("mapsDone = %d, want 1", c.mapsDone)
	}
	if r := c.workers["w-h1:1"].resets; r != 1 {
		t.Errorf("resets of the holder = %d, want 1", r)
	}
	if r := c.workers["w-h2:1"].resets; r != 0 {
		t.Errorf("resets of another worker = %d, want 0", r)
	}
	checkAddrInvariants(t, c)
	if r := request(t, c, t0); r.Type != MapTask {
		t.Errorf("after the reset, want a map task first, got %v", r.Type)
	}
}

// TestFetchFailureStaleAttempt: a report from a replaced attempt, or for a
// reduce task already done, changes nothing, even with the holder's address.
func TestFetchFailureStaleAttempt(t *testing.T) {
	c := reducePhase(t, []string{"h1:1"}, 2)
	late := t0.Add(taskTimeout + time.Second)
	request(t, c, late) // idle tasks come before late ones: this one gets reduce 1
	if r := request(t, c, late); r.Type != ReduceTask || r.TaskID != 0 || r.Attempt != 2 {
		t.Fatalf("want reduce 0 reassigned as attempt 2, got %v %d attempt %d", r.Type, r.TaskID, r.Attempt)
	}

	fetchFailure(t, c, 0, 1, 0, "h1:1") // attempt 1 was replaced
	if s := c.reduceTasks[0].state; s != inProgress {
		t.Errorf("reduce 0 state = %v, want inProgress (attempt 2 still runs)", s)
	}
	if c.mapsDone != 1 || c.mapTasks[0].addr != "h1:1" {
		t.Errorf("map 0 changed by a stale report: %+v", c.mapTasks[0])
	}

	report(t, c, ReduceTask, 0, 2)
	fetchFailure(t, c, 0, 2, 0, "h1:1") // reduce 0 is done
	if c.reduceTasks[0].state != done || c.mapsDone != 1 {
		t.Errorf("a report for a done reduce changed the state")
	}
	checkAddrInvariants(t, c)
}

// TestFetchFailureDifferentAddr is invariant 4 of the design doc: a fetch
// failure for an address that no longer holds the map changes no map task,
// but frees the reporter's reduce task if its attempt is current.
func TestFetchFailureDifferentAddr(t *testing.T) {
	c := reducePhase(t, []string{"h1:1", "h2:1"}, 1)

	fetchFailure(t, c, 0, 1, 0, "h9:1")

	if s := c.reduceTasks[0].state; s != idle {
		t.Errorf("reduce 0 state = %v, want idle", s)
	}
	if c.mapsDone != 2 || c.mapTasks[0].addr != "h1:1" {
		t.Errorf("map 0 changed by a different address: %+v", c.mapTasks[0])
	}
	checkAddrInvariants(t, c)
}

// TestFetchFailureEmptyAddr: an empty Addr never resets maps, even when a
// done map task's addr is also empty (here: reported without an address).
func TestFetchFailureEmptyAddr(t *testing.T) {
	c := newCoordinator([]string{"a"}, 1)
	request(t, c, t0)
	report(t, c, MapTask, 0, 1) // no Addr: map 0 is done with addr ""
	if r := request(t, c, t0); r.Type != ReduceTask {
		t.Fatalf("want reduce 0, got %v", r.Type)
	}

	fetchFailure(t, c, 0, 1, 0, "")

	if s := c.reduceTasks[0].state; s != idle {
		t.Errorf("reduce 0 state = %v, want idle", s)
	}
	if c.mapTasks[0].state != done || c.mapsDone != 1 {
		t.Errorf("map 0 reset by an empty Addr: %+v", c.mapTasks[0])
	}
}

// TestFetchFailureAlreadyResetMap: once the holder's maps were reset, a
// second report naming the same address (from another reducer) only frees
// that reducer's task: addr was cleared, so nothing matches it any more.
func TestFetchFailureAlreadyResetMap(t *testing.T) {
	c := reducePhase(t, []string{"h1:1", "h2:1"}, 2)
	if r := request(t, c, t0); r.Type != ReduceTask || r.TaskID != 1 {
		t.Fatalf("want reduce 1, got %v %d", r.Type, r.TaskID)
	}

	fetchFailure(t, c, 0, 1, 0, "h1:1") // resets map 0
	fetchFailure(t, c, 1, 1, 0, "h1:1") // stale address now

	if s := c.reduceTasks[1].state; s != idle {
		t.Errorf("reduce 1 state = %v, want idle", s)
	}
	if r := c.workers["w-h1:1"].resets; r != 1 {
		t.Errorf("resets = %d, want 1 (the second report must not count)", r)
	}
	if c.mapsDone != 1 || c.mapTasks[1].state != done {
		t.Errorf("map 1 (held at h2:1) changed: %+v", c.mapTasks[1])
	}
	checkAddrInvariants(t, c)
}

// TestSecondResetLogsError: when the maps of the same worker are reset a
// second time, the coordinator logs an error naming it, even without
// MR_VERBOSE.
func TestSecondResetLogsError(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	defer log.SetOutput(os.Stderr)

	c := reducePhase(t, []string{"h1:1"}, 1)
	fetchFailure(t, c, 0, 1, 0, "h1:1") // first reset: no error
	if buf.Len() != 0 {
		t.Fatalf("first reset logged %q, want nothing", buf.String())
	}

	// The same worker runs map 0 again, then reduce 0 fails on it again.
	if r := requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w-h1:1", Addr: "h1:1"}); r.Type != MapTask {
		t.Fatalf("want map 0 again, got %v", r.Type)
	}
	args := ReportTaskArgs{WorkerID: "w-h1:1", Addr: "h1:1", Type: MapTask, TaskID: 0, Attempt: 2}
	if err := c.ReportTask(&args, &ReportTaskReply{}); err != nil {
		t.Fatal(err)
	}
	r := request(t, c, t0)
	fetchFailure(t, c, 0, r.Attempt, 0, "h1:1")

	if c.workers["w-h1:1"].resets != 2 {
		t.Fatalf("resets = %d, want 2", c.workers["w-h1:1"].resets)
	}
	if out := buf.String(); !strings.Contains(out, "w-h1:1") || !strings.Contains(out, "security group") {
		t.Fatalf("second reset logged %q, want an error naming the worker and the security group", out)
	}
}

// TestRequestTaskSendsContentAndMapAddrs: a map task carries its input from
// memory, and a reduce task carries the address of every map's output.
func TestRequestTaskSendsContentAndMapAddrs(t *testing.T) {
	c := newCoordinator([]string{"a.txt", "b.txt"}, 1)
	c.mapTasks[0].content = []byte("alpha")
	c.mapTasks[1].content = []byte("beta")

	addrs := []string{"h1:1", "h2:1"}
	for _, addr := range addrs {
		r := requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w-" + addr, Addr: addr})
		if want := c.mapTasks[r.TaskID].content; string(r.Content) != string(want) {
			t.Errorf("map %d: Content = %q, want %q", r.TaskID, r.Content, want)
		}
		args := ReportTaskArgs{WorkerID: "w-" + addr, Addr: addr, Type: MapTask, TaskID: r.TaskID, Attempt: r.Attempt}
		c.ReportTask(&args, &ReportTaskReply{})
	}

	r := request(t, c, t0)
	if r.Type != ReduceTask || len(r.MapAddrs) != 2 || r.MapAddrs[0] != addrs[0] || r.MapAddrs[1] != addrs[1] {
		t.Fatalf("reduce reply: %v with MapAddrs %q, want %q", r.Type, r.MapAddrs, addrs)
	}
}

// TestLoadInputs: every input is read into its map task; an unreadable one
// is an error that names the file.
func TestLoadInputs(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.txt")
	if err := os.WriteFile(a, []byte("alpha"), 0o644); err != nil {
		t.Fatal(err)
	}

	c := newCoordinator([]string{a}, 1)
	if err := loadInputs(c); err != nil {
		t.Fatalf("loadInputs: %v", err)
	}
	if got := string(c.mapTasks[0].content); got != "alpha" {
		t.Errorf("content = %q, want %q", got, "alpha")
	}

	missing := filepath.Join(dir, "missing.txt")
	err := loadInputs(newCoordinator([]string{a, missing}, 1))
	if err == nil || !strings.Contains(err.Error(), missing) {
		t.Fatalf("loadInputs with a missing file: got %v, want an error naming %s", err, missing)
	}
}

// TestAllReducesDoneEndsJob: once every reduce task is done the job is done,
// even if a fetch failure reset map tasks in the meantime. Here attempt 2 of
// reduce 0 reports a fetch failure (maps reset), then the timed-out attempt 1
// reports done: the reset maps must not run again.
func TestAllReducesDoneEndsJob(t *testing.T) {
	c := reducePhase(t, []string{"h1:1"}, 1)
	late := t0.Add(taskTimeout + time.Second)
	if r := request(t, c, late); r.Type != ReduceTask || r.Attempt != 2 {
		t.Fatalf("want reduce 0 attempt 2, got %v attempt %d", r.Type, r.Attempt)
	}

	fetchFailure(t, c, 0, 2, 0, "h1:1") // resets map 0
	if c.mapsDone != 0 {
		t.Fatalf("mapsDone = %d, want 0 after the reset", c.mapsDone)
	}
	report(t, c, ReduceTask, 0, 1) // the old attempt finishes anyway

	if !doneAfterGrace(c) {
		t.Error("every reduce task is done, but Done() is false")
	}
	if r := request(t, c, late); r.Type != ExitTask {
		t.Errorf("every reduce task is done, but RequestTask answered %v, want ExitTask", r.Type)
	}
}

// reduceReport sends a reduce report for task id carrying output, and
// returns the coordinator's error.
func reduceReport(c *Coordinator, id int, output string) error {
	args := ReportTaskArgs{WorkerID: "w", Type: ReduceTask, TaskID: id, Attempt: 1, Output: []byte(output)}
	return c.ReportTask(&args, &ReportTaskReply{})
}

// TestReduceReportStoresOutput is invariant 2 of the design doc: a reduce
// report writes mr-out-Y with the bytes it carries into the coordinator's
// output directory before the task counts as done, and a second report for
// the same task changes nothing.
func TestReduceReportStoresOutput(t *testing.T) {
	c := reducePhase(t, []string{"h1:1"}, 1)
	c.outDir = t.TempDir()
	path := filepath.Join(c.outDir, "mr-out-0")

	if err := reduceReport(c, 0, "a 1\nb 2\n"); err != nil {
		t.Fatalf("first report: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "a 1\nb 2\n" {
		t.Fatalf("mr-out-0 = %q, %v; want the reported bytes", got, err)
	}
	if c.reduceTasks[0].state != done || c.reducesDone != 1 {
		t.Fatalf("after the report: state %v, reducesDone %d; want done, 1", c.reduceTasks[0].state, c.reducesDone)
	}

	if err := reduceReport(c, 0, "different\n"); err != nil {
		t.Fatalf("second report: %v", err)
	}
	if got, _ := os.ReadFile(path); string(got) != "a 1\nb 2\n" {
		t.Errorf("a second report changed mr-out-0 to %q", got)
	}
	if c.reducesDone != 1 {
		t.Errorf("reducesDone = %d after a second report, want 1", c.reducesDone)
	}
	if names, _ := filepath.Glob(filepath.Join(c.outDir, "mr-tmp-*")); len(names) != 0 {
		t.Errorf("temporary files left behind: %v", names)
	}
}

// TestReduceReportWriteFails: if the output cannot be stored, the report
// returns an error and the task is not done, so it is reassigned later.
func TestReduceReportWriteFails(t *testing.T) {
	c := reducePhase(t, []string{"h1:1"}, 1)
	c.outDir = filepath.Join(t.TempDir(), "missing") // does not exist: the write fails

	if err := reduceReport(c, 0, "a 1\n"); err == nil {
		t.Fatal("report with an unwritable output directory: want an error, got nil")
	}
	if c.reduceTasks[0].state == done || c.reducesDone != 0 || c.Done() {
		t.Fatalf("the task counts as done although its output was not stored")
	}
}

// TestMapReportWritesNothing: only reduce reports produce output files.
func TestMapReportWritesNothing(t *testing.T) {
	c := newCoordinator([]string{"a"}, 1)
	c.outDir = t.TempDir()
	request(t, c, t0)
	report(t, c, MapTask, 0, 1)

	if names := listDir(t, c.outDir); len(names) != 0 {
		t.Fatalf("a map report wrote %v", names)
	}
}

// progressReport sends a ReportTaskProgress to c at time now, as a worker's
// periodic reporter would.
func progressReport(t *testing.T, c *Coordinator, now time.Time, args ReportProgressArgs) {
	t.Helper()
	c.now = func() time.Time { return now }
	if err := c.ReportTaskProgress(&args, &ReportProgressReply{}); err != nil {
		t.Fatalf("ReportTaskProgress(%+v) returned error: %v", args, err)
	}
}

// TestProgressReportUpdatesAttempt: a report from the current attempt
// records its progress and time; a report from an old attempt or from
// another worker is stale and changes nothing.
func TestProgressReportUpdatesAttempt(t *testing.T) {
	c := newCoordinator([]string{"a"}, 1)
	requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w1"}) // map 0, attempt 1

	t3 := t0.Add(3 * time.Second)
	progressReport(t, c, t3, ReportProgressArgs{WorkerID: "w1", Type: MapTask, TaskID: 0, Attempt: 1, Progress: 0.4})
	if cur := c.mapTasks[0].current; cur.progress != 0.4 || !cur.lastReportTime.Equal(t3) {
		t.Fatalf("after a current report: progress %v, lastReportTime %v; want 0.4, %v", cur.progress, cur.lastReportTime, t3)
	}

	t5 := t0.Add(5 * time.Second)
	progressReport(t, c, t5, ReportProgressArgs{WorkerID: "w1", Type: MapTask, TaskID: 0, Attempt: 2, Progress: 0.9}) // no attempt 2
	progressReport(t, c, t5, ReportProgressArgs{WorkerID: "w2", Type: MapTask, TaskID: 0, Attempt: 1, Progress: 0.9}) // not w2's
	if cur := c.mapTasks[0].current; cur.progress != 0.4 || !cur.lastReportTime.Equal(t3) {
		t.Fatalf("stale reports changed the attempt: progress %v, lastReportTime %v", cur.progress, cur.lastReportTime)
	}
}

// TestProgressReportInvalidIgnored: a report with a type that is not a task
// or an out-of-range ID is ignored without error or panic (a panic in an
// RPC handler would kill the coordinator).
func TestProgressReportInvalidIgnored(t *testing.T) {
	c := newCoordinator([]string{"a"}, 1)
	request(t, c, t0)
	for _, args := range []ReportProgressArgs{
		{Type: WaitTask, TaskID: 0},
		{Type: ExitTask, TaskID: 0},
		{Type: TaskType(99), TaskID: 0},
		{Type: MapTask, TaskID: -1},
		{Type: MapTask, TaskID: 1},
		{Type: ReduceTask, TaskID: 1},
	} {
		progressReport(t, c, t0, args) // fails the test on an error; a panic would crash it
	}
}

// TestReportingTaskIsNotReassigned: the timeout counts from the last
// progress report, so a task that keeps reporting is not reassigned after
// 10 s, while a silent one is.
func TestReportingTaskIsNotReassigned(t *testing.T) {
	c := newCoordinator([]string{"a", "b"}, 1)
	requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w1"}) // map 0: will report
	requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w2"}) // map 1: silent

	t8 := t0.Add(8 * time.Second)
	progressReport(t, c, t8, ReportProgressArgs{WorkerID: "w1", Type: MapTask, TaskID: 0, Attempt: 1, Progress: 0.5})

	late := t0.Add(taskTimeout + time.Second) // 11 s after the start, 3 s after map 0's report
	r := requestAs(t, c, late, RequestTaskArgs{WorkerID: "w3"})
	if r.Type != MapTask || r.TaskID != 1 {
		t.Fatalf("at 11 s: got %v %d, want the silent map 1 reassigned", r.Type, r.TaskID)
	}
	if r := requestAs(t, c, late, RequestTaskArgs{WorkerID: "w4"}); r.Type != WaitTask {
		t.Fatalf("at 11 s: got %v %d, want WaitTask (map 0 reported 3 s ago)", r.Type, r.TaskID)
	}
}

// sec returns t0 plus s seconds.
func sec(s float64) time.Time {
	return t0.Add(time.Duration(s * float64(time.Second)))
}

// completeMap runs map task id from start to end on worker w (an assignment
// at start, a report at end), so the coordinator records a duration of
// end - start. It fails the test if the assignment is not map id.
func completeMap(t *testing.T, c *Coordinator, w string, id int, start, end time.Time) {
	t.Helper()
	r := requestAs(t, c, start, RequestTaskArgs{WorkerID: w})
	if r.Type != MapTask || r.TaskID != id {
		t.Fatalf("want map %d for %s, got %v %d", id, w, r.Type, r.TaskID)
	}
	c.now = func() time.Time { return end }
	args := ReportTaskArgs{WorkerID: w, Type: MapTask, TaskID: id, Attempt: r.Attempt}
	if err := c.ReportTask(&args, &ReportTaskReply{}); err != nil {
		t.Fatal(err)
	}
}

// specCoordinator returns a coordinator with speculation on (whatever
// MR_SPECULATE says), where maps 0..len(ds)-1 completed in ds seconds each,
// and the remaining maps are running on worker "slow", started at t0.
func specCoordinator(t *testing.T, nMaps int, ds []float64) *Coordinator {
	t.Helper()
	c := newCoordinator(make([]string, nMaps), 1)
	c.speculate = true
	for id := len(ds); id < nMaps; id++ { // the running maps go out first, to "slow"
		c.mapTasks[id].state = inProgress
		c.mapTasks[id].attempt = 1
		c.mapTasks[id].current = run{worker: "slow", attempt: 1, startTime: t0, lastReportTime: t0}
	}
	for id, d := range ds {
		completeMap(t, c, "fast", id, t0, sec(d))
	}
	return c
}

// TestNoCopyForNormalSpread: with completed maps of 2 to 5 s (the job count
// test's spread), a map running for 6.5 s and still reporting gets no copy.
func TestNoCopyForNormalSpread(t *testing.T) {
	c := specCoordinator(t, 5, []float64{2, 3.5, 5, 4})
	progressReport(t, c, sec(6), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 4, Attempt: 1})
	if r := requestAs(t, c, sec(6.5), RequestTaskArgs{WorkerID: "idle"}); r.Type != WaitTask {
		t.Fatalf("at 6.5 s: got %v %d, want WaitTask (no copy for normal variance)", r.Type, r.TaskID)
	}
}

// TestNoCopyEarlyInJob: only short maps (about 2 s) have completed, so twice
// their mean is about 4 s; the 7 s floor still protects a normal 5.5 s map.
// At 7.5 s, still reporting, it gets a copy.
func TestNoCopyEarlyInJob(t *testing.T) {
	c := specCoordinator(t, 3, []float64{2, 2.1})
	progressReport(t, c, sec(5), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 2, Attempt: 1})
	if r := requestAs(t, c, sec(5.5), RequestTaskArgs{WorkerID: "idle"}); r.Type != WaitTask {
		t.Fatalf("at 5.5 s: got %v %d, want WaitTask (under the 7 s floor)", r.Type, r.TaskID)
	}
	progressReport(t, c, sec(7), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 2, Attempt: 1})
	if r := requestAs(t, c, sec(7.5), RequestTaskArgs{WorkerID: "idle"}); r.Type != MapTask || r.TaskID != 2 {
		t.Fatalf("at 7.5 s: got %v %d, want a copy of map 2", r.Type, r.TaskID)
	}
}

// TestCopyGoesToAnotherWorker: a task well past the threshold gets a backup,
// never on the worker already running it. The backup leaves the original
// attempt's worker, start and last report unchanged.
func TestCopyGoesToAnotherWorker(t *testing.T) {
	c := specCoordinator(t, 3, []float64{2, 3})
	progressReport(t, c, sec(9), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 2, Attempt: 1, Progress: 0.5})
	before := c.mapTasks[2].current

	if r := requestAs(t, c, sec(9.5), RequestTaskArgs{WorkerID: "slow"}); r.Type != WaitTask {
		t.Fatalf("the worker running map 2 got %v %d, want WaitTask", r.Type, r.TaskID)
	}
	r := requestAs(t, c, sec(9.5), RequestTaskArgs{WorkerID: "idle"})
	if r.Type != MapTask || r.TaskID != 2 || r.Attempt != 2 {
		t.Fatalf("got %v %d attempt %d, want a copy of map 2 as attempt 2", r.Type, r.TaskID, r.Attempt)
	}
	m := c.mapTasks[2]
	if m.current != before {
		t.Errorf("the copy changed the original attempt: %+v, was %+v", m.current, before)
	}
	if m.backup == nil || m.backup.worker != "idle" || m.backup.attempt != 2 ||
		!m.backup.startTime.Equal(sec(9.5)) || !m.backup.lastReportTime.Equal(sec(9.5)) {
		t.Errorf("backup = %+v, want worker idle, attempt 2, started and last heard at 9.5 s", m.backup)
	}
}

// TestCopyPicksLongestTimeLeft: among several candidates, the copy goes to
// the one with the longest LATE estimate of time left.
func TestCopyPicksLongestTimeLeft(t *testing.T) {
	c := specCoordinator(t, 4, []float64{2})
	// At 10 s: map 1 is at 0.9 (about 1 s left), map 2 at 0.2 (about 40 s
	// left), map 3 at 0.5 (about 10 s left).
	for id, p := range map[int]float64{1: 0.9, 2: 0.2, 3: 0.5} {
		progressReport(t, c, sec(9.9), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: id, Attempt: 1, Progress: p})
	}
	if r := requestAs(t, c, sec(10), RequestTaskArgs{WorkerID: "idle"}); r.TaskID != 2 {
		t.Fatalf("copied map %d, want map 2 (longest time left)", r.TaskID)
	}
}

// TestSpeculativeCap: at most two backups run at the same time.
func TestSpeculativeCap(t *testing.T) {
	c := specCoordinator(t, 4, []float64{2})
	for id := 1; id < 4; id++ {
		progressReport(t, c, sec(9.9), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: id, Attempt: 1})
	}
	for _, w := range []string{"a", "b"} {
		if r := requestAs(t, c, sec(10), RequestTaskArgs{WorkerID: w}); r.Type != MapTask {
			t.Fatalf("%s: got %v, want a copy", w, r.Type)
		}
	}
	if r := requestAs(t, c, sec(10), RequestTaskArgs{WorkerID: "c"}); r.Type != WaitTask {
		t.Fatalf("third copy: got %v %d, want WaitTask (cap of 2)", r.Type, r.TaskID)
	}
	if n := c.backupsRunning(); n != 2 {
		t.Errorf("backupsRunning = %d, want 2", n)
	}
}

// TestBothAttemptsReport: progress reports from the original and from the
// backup are both accepted; reports from other workers or attempts are not.
// The task is late only when both attempts have been silent for 10 s.
func TestBothAttemptsReport(t *testing.T) {
	c := specCoordinator(t, 2, []float64{2})
	progressReport(t, c, sec(8), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 1, Attempt: 1})
	requestAs(t, c, sec(8), RequestTaskArgs{WorkerID: "copy"}) // backup: attempt 2

	progressReport(t, c, sec(9), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 1, Attempt: 1, Progress: 0.3})
	progressReport(t, c, sec(12), ReportProgressArgs{WorkerID: "copy", Type: MapTask, TaskID: 1, Attempt: 2, Progress: 0.6})
	progressReport(t, c, sec(13), ReportProgressArgs{WorkerID: "copy", Type: MapTask, TaskID: 1, Attempt: 1, Progress: 0.9}) // wrong worker
	progressReport(t, c, sec(13), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 1, Attempt: 3, Progress: 0.9}) // no attempt 3
	m := c.mapTasks[1]
	if m.current.progress != 0.3 || !m.current.lastReportTime.Equal(sec(9)) {
		t.Errorf("original: %+v, want progress 0.3 at 9 s", m.current)
	}
	if m.backup.progress != 0.6 || !m.backup.lastReportTime.Equal(sec(12)) {
		t.Errorf("backup: %+v, want progress 0.6 at 12 s", m.backup)
	}

	// The original is silent since 9 s, the backup reported at 12 s: at
	// 20 s the task is not late, at 22.5 s it is, and the backup is dropped.
	if r := requestAs(t, c, sec(20), RequestTaskArgs{WorkerID: "other"}); r.Type != WaitTask {
		t.Fatalf("at 20 s: got %v %d, want WaitTask (the backup reported 8 s ago)", r.Type, r.TaskID)
	}
	r := requestAs(t, c, sec(22.5), RequestTaskArgs{WorkerID: "other"})
	if r.Type != MapTask || r.TaskID != 1 || c.mapTasks[1].backup != nil {
		t.Fatalf("at 22.5 s: got %v %d, backup %+v; want map 1 reassigned and no backup", r.Type, r.TaskID, c.mapTasks[1].backup)
	}
}

// TestFirstCompletionWins: whichever attempt reports first completes the
// task (its address is the one recorded) and the backup is cleared; the
// other attempt's later report changes nothing.
func TestFirstCompletionWins(t *testing.T) {
	c := specCoordinator(t, 2, []float64{2})
	progressReport(t, c, sec(8), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 1, Attempt: 1})
	requestAs(t, c, sec(8), RequestTaskArgs{WorkerID: "copy"}) // backup: attempt 2

	c.now = func() time.Time { return sec(10) }
	for _, a := range []ReportTaskArgs{
		{WorkerID: "copy", Addr: "copy:1", Type: MapTask, TaskID: 1, Attempt: 2}, // the backup wins
		{WorkerID: "slow", Addr: "slow:1", Type: MapTask, TaskID: 1, Attempt: 1},
	} {
		if err := c.ReportTask(&a, &ReportTaskReply{}); err != nil {
			t.Fatal(err)
		}
	}
	m := c.mapTasks[1]
	if m.state != done || m.addr != "copy:1" || m.backup != nil || c.mapsDone != 2 {
		t.Fatalf("after both reports: state %v, addr %q, backup %+v, mapsDone %d; want done, copy:1, nil, 2",
			m.state, m.addr, m.backup, c.mapsDone)
	}
	if d := c.mapDurations; d.count != 2 || d.max != 2*time.Second {
		t.Errorf("map durations = %+v, want 2 completions, longest 2 s (the backup ran 2 s)", d)
	}
}

// TestFetchFailureResetClearsBackup: a map reset by a fetch failure has no
// backup, and a reduce whose backup fails keeps its original attempt.
func TestFetchFailureResetClearsBackup(t *testing.T) {
	c := reducePhase(t, []string{"h1:1"}, 1)             // reduce 0 attempt 1, worker ""
	c.mapTasks[0].backup = &run{worker: "x", attempt: 9} // cannot happen for a done map; the reset must clear it anyway
	c.reduceTasks[0].attempt = 2
	c.reduceTasks[0].backup = &run{worker: "copy", attempt: 2, startTime: t0, lastReportTime: t0}

	fetchFailure(t, c, 0, 2, 0, "h1:1") // the backup cannot fetch from the holder
	if m := c.mapTasks[0]; m.state != idle || m.backup != nil {
		t.Errorf("map 0 after the reset: state %v, backup %+v; want idle, nil", m.state, m.backup)
	}
	if r := c.reduceTasks[0]; r.state != inProgress || r.backup != nil || r.current.attempt != 1 {
		t.Errorf("reduce 0: state %v, backup %+v, current attempt %d; want the original attempt 1 still running",
			r.state, r.backup, r.current.attempt)
	}
}

// TestSpeculateOff: with MR_SPECULATE=0 no copy is ever made.
func TestSpeculateOff(t *testing.T) {
	t.Setenv("MR_SPECULATE", "0")
	c := newCoordinator(make([]string, 2), 1)
	if c.speculate {
		t.Fatal("MR_SPECULATE=0 but speculation is on")
	}
	completeMap(t, c, "fast", 0, t0, sec(2))
	requestAs(t, c, sec(2), RequestTaskArgs{WorkerID: "slow"}) // map 1
	progressReport(t, c, sec(9.9), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 1, Attempt: 1})
	if r := requestAs(t, c, sec(10), RequestTaskArgs{WorkerID: "idle"}); r.Type != WaitTask {
		t.Fatalf("got %v %d, want WaitTask (speculation off)", r.Type, r.TaskID)
	}
}

// TestNoCopyBeforeAnyCompletion: without a completed task of the same type
// there is nothing to compare with, so no copy, however long a task runs.
func TestNoCopyBeforeAnyCompletion(t *testing.T) {
	c := specCoordinator(t, 1, nil) // map 0 running on "slow", nothing completed
	progressReport(t, c, sec(9.9), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 0, Attempt: 1})
	if r := requestAs(t, c, sec(10), RequestTaskArgs{WorkerID: "idle"}); r.Type != WaitTask {
		t.Fatalf("got %v %d, want WaitTask (no completed map yet)", r.Type, r.TaskID)
	}
}

// TestThresholdTwiceMean: when twice the mean of the completed durations is
// above both the 7 s floor and the longest (completed 8 s and 9 s: 17 s), it
// is the threshold: no copy at 12 s, a copy at 18 s.
func TestThresholdTwiceMean(t *testing.T) {
	c := specCoordinator(t, 3, []float64{8, 9})
	progressReport(t, c, sec(11.5), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 2, Attempt: 1})
	if r := requestAs(t, c, sec(12), RequestTaskArgs{WorkerID: "idle"}); r.Type != WaitTask {
		t.Fatalf("at 12 s: got %v %d, want WaitTask (threshold 17 s)", r.Type, r.TaskID)
	}
	progressReport(t, c, sec(17.5), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 2, Attempt: 1})
	if r := requestAs(t, c, sec(18), RequestTaskArgs{WorkerID: "idle"}); r.Type != MapTask || r.TaskID != 2 {
		t.Fatalf("at 18 s: got %v %d, want a copy of map 2", r.Type, r.TaskID)
	}
}

// TestThresholdLongest: when the longest completed duration is above both
// the 7 s floor and twice the mean (completed 1, 1, 1 and 12 s: 12 s), it is
// the threshold: no copy at 9 s, a copy at 13 s.
func TestThresholdLongest(t *testing.T) {
	c := specCoordinator(t, 5, []float64{1, 1, 1, 12})
	progressReport(t, c, sec(8.5), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 4, Attempt: 1})
	if r := requestAs(t, c, sec(9), RequestTaskArgs{WorkerID: "idle"}); r.Type != WaitTask {
		t.Fatalf("at 9 s: got %v %d, want WaitTask (threshold 12 s)", r.Type, r.TaskID)
	}
	progressReport(t, c, sec(12.5), ReportProgressArgs{WorkerID: "slow", Type: MapTask, TaskID: 4, Attempt: 1})
	if r := requestAs(t, c, sec(13), RequestTaskArgs{WorkerID: "idle"}); r.Type != MapTask || r.TaskID != 4 {
		t.Fatalf("at 13 s: got %v %d, want a copy of map 4", r.Type, r.TaskID)
	}
}

// TestFetchFailureOfOriginalPromotesBackup: when the original attempt of a
// reduce task with a backup cannot fetch, the backup becomes the current
// attempt (its worker, attempt and start) and the task stays in progress;
// later reports from the old original are stale.
func TestFetchFailureOfOriginalPromotesBackup(t *testing.T) {
	c := reducePhase(t, []string{"h1:1"}, 1) // reduce 0: attempt 1, worker ""
	backup := run{worker: "copy", attempt: 2, startTime: sec(8), lastReportTime: sec(8)}
	c.reduceTasks[0].attempt = 2
	c.reduceTasks[0].backup = &backup

	fetchFailure(t, c, 0, 1, 0, "") // the original fails; an empty Addr resets no map
	r := c.reduceTasks[0]
	if r.state != inProgress || r.backup != nil || r.current != backup {
		t.Fatalf("after the original's failure: state %v, current %+v, backup %+v; want in progress with the former backup as current",
			r.state, r.current, r.backup)
	}

	fetchFailure(t, c, 0, 1, 0, "") // the old original again: stale
	progressReport(t, c, sec(9), ReportProgressArgs{WorkerID: "", Type: ReduceTask, TaskID: 0, Attempt: 1, Progress: 0.9})
	if r := c.reduceTasks[0]; r.state != inProgress || r.current != backup {
		t.Errorf("reports from the old original changed the task: state %v, current %+v", r.state, r.current)
	}
}

// TestSpeculateOnByDefault: with MR_SPECULATE unset (or empty),
// newCoordinator turns speculation on.
func TestSpeculateOnByDefault(t *testing.T) {
	t.Setenv("MR_SPECULATE", "")
	if c := newCoordinator([]string{"a"}, 1); !c.speculate {
		t.Fatal("MR_SPECULATE unset, but speculation is off")
	}
}

// doneAfterGrace returns what Done() says once the exit grace has passed, as
// main/mrcoordinator.go would see it: a first call starts the grace, a second
// one comes exitGrace later. It leaves c on a fixed clock.
func doneAfterGrace(c *Coordinator) bool {
	start := c.now()
	c.now = func() time.Time { return start }
	c.Done()
	c.now = func() time.Time { return start.Add(exitGrace) }
	return c.Done()
}

// TestDoneWaitsForGrace: Done() returns true only once the job has been done
// for exitGrace, so idle workers can still get ExitTask.
func TestDoneWaitsForGrace(t *testing.T) {
	c := newCoordinator([]string{"a"}, 1)
	request(t, c, t0)
	report(t, c, MapTask, 0, 1)
	request(t, c, t0)
	report(t, c, ReduceTask, 0, 1)

	for _, tc := range []struct {
		at   time.Time
		want bool
	}{
		{t0, false}, // the job is done: the grace starts
		{t0.Add(exitGrace - time.Millisecond), false}, // still within the grace
		{t0.Add(exitGrace), true},                     // the grace is over
	} {
		c.now = func() time.Time { return tc.at }
		if got := c.Done(); got != tc.want {
			t.Errorf("Done() at %v after the end = %v, want %v", tc.at.Sub(t0), got, tc.want)
		}
	}
	if r := request(t, c, t0.Add(exitGrace)); r.Type != ExitTask {
		t.Errorf("a worker asking during the grace got %v, want ExitTask", r.Type)
	}
}

// TestReportForUnassignedTask: a coordinator accepts the completion of a task
// it never handed out, whatever the attempt (first report wins). A restarted
// coordinator receives such reports from workers of the previous one (2.2).
func TestReportForUnassignedTask(t *testing.T) {
	c := newCoordinator([]string{"a"}, 1)
	c.outDir = t.TempDir()

	args := ReportTaskArgs{WorkerID: "old", Addr: "old:1", Type: MapTask, TaskID: 0, Attempt: 3}
	if err := c.ReportTask(&args, &ReportTaskReply{}); err != nil {
		t.Fatal(err)
	}
	if m := c.mapTasks[0]; m.state != done || m.addr != "old:1" || c.mapsDone != 1 {
		t.Fatalf("map 0 after an unassigned report: state %v, addr %q, mapsDone %d; want done, old:1, 1", m.state, m.addr, c.mapsDone)
	}

	if err := reduceReport(c, 0, "a 1\n"); err != nil { // reduce 0 was never handed out either
		t.Fatal(err)
	}
	if c.reduceTasks[0].state != done || c.reducesDone != 1 {
		t.Fatalf("reduce 0 after an unassigned report: state %v, reducesDone %d; want done, 1", c.reduceTasks[0].state, c.reducesDone)
	}
	if got := readOrEmpty(t, filepath.Join(c.outDir, "mr-out-0")); got != "a 1\n" {
		t.Errorf("mr-out-0 = %q, want the reported output", got)
	}
}

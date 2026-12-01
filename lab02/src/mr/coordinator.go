package mr

import (
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// taskTimeout: how long the coordinator waits for a task to be reported done
// before it assumes the worker has died and gives the task to another worker.
const taskTimeout = 10 * time.Second

// minSpeculateAfter: a task is never copied before it has run this long, even
// if the tasks completed so far were much shorter (2.3). Early in a job the
// first tasks to finish are the short ones: in the job count test maps take
// 2 to 5 s, so after the first ~2 s maps, twice their mean is ~4 s and a
// normal 4.5 s map would be copied. 7 s clears that spread with a 2 s margin
// (RPC and -race overhead included) and stays under the 10 s timeout.
const minSpeculateAfter = 7 * time.Second

// exitGrace: Done() returns true only after the job has been done for this
// long (2.2). main/mrcoordinator.go exits about 1 s after Done() returns true,
// and a worker that cannot reach the coordinator no longer assumes the job is
// done: it retries for coordinatorWait. The grace lets idle workers, which
// ask for work every 500 ms, receive ExitTask first.
const exitGrace = 2 * time.Second

// life cycle of one map or reduce task.
type taskState int

const (
	idle       taskState = iota // not handed out yet
	inProgress                  // handed out to a worker, not reported done yet
	done                        // reported done by a worker
)

// task is the coordinator's bookkeeping for one map or reduce task. It is only used
// in the coordinator, so its fields are lowercase.
type task struct {
	state    taskState
	current  run    // the attempt handed out last, other than a backup
	backup   *run   // a speculative copy of current, running at the same time, or nil (2.3)
	filename string // input file; only used for map tasks
	attempt  int    // how many times a task has been handed out
	addr     string // map only: where the done output can be fetched, set by the map report
	content  []byte // map only: the input file's contents, read once by loadInputs
}

// run describes one attempt of a task. It is a struct of its own so that 2.3
// can keep several attempts of the same task (speculative copies).
type run struct {
	worker         string    // WorkerID of the worker running this attempt
	attempt        int       // this attempt's number: task.attempt when it was handed out
	startTime      time.Time // when the attempt was handed out
	lastReportTime time.Time // when the worker last reported progress
	progress       float64   // 0.0 to 1.0, as reported by the worker
	restored       bool      // reloaded after a restart (2.2): startTime is the restart, not the real start
}

// workerInfo is what the coordinator knows about one worker, by WorkerID.
type workerInfo struct {
	addr   string // file server address, as last sent in RequestTask
	resets int    // how many times its done maps were reset (ReportFetchFailure)
}

// durations summarises how long the completed tasks of one type took, from
// assignment to report: what "normal" means for the speculation rule (2.3).
type durations struct {
	count int
	sum   time.Duration
	max   time.Duration
}

type Coordinator struct {
	mu          sync.Mutex // protects every field below: each RPC runs in its own goroutine
	mapTasks    []task     // one per input file; the index is the map task number X
	reduceTasks []task     // nReduce of them; the index is the reduce task number Y
	nReduce     int
	mapsDone    int              // number of map tasks in state done
	reducesDone int              // number of reduce tasks in state done
	now         func() time.Time //the clock: time.Now, or a fake clock in tests.

	workers map[string]workerInfo // every worker that asked for work, by WorkerID
	verbose bool                  // MR_VERBOSE=1: log assignments, fetch failures and map resets
	outDir  string                // where reduce reports' mr-out-Y files are written

	speculate       bool      // speculative copies on (2.3); MR_SPECULATE=0 turns them off
	speculativeCap  int       // how many backups may run at the same time, over both phases
	mapDurations    durations // completed map tasks, for the speculation rule
	reduceDurations durations // completed reduce tasks, for the speculation rule

	doneSince time.Time // when Done() first saw the job done; zero until then (2.2)
	statePath string    // the state file (2.2); "" turns persistence off (unit tests)
	finished  bool      // Done() returned true: the state file is removed and not written again
}

// Your code here -- RPC handlers for the worker to call.

// RequestTask is called by a worker that wants work. It hands out a map task
// while the map phase lasts, then a reduce task, and finally ExitTask. When
// every task of the current phase is already taken, it answers WaitTask.
// It also records the worker's address, so a later map report can say where
// that map's output lives.
func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if args.WorkerID != "" { // an empty ID (old callers, unit tests) is not recorded
		w := c.workers[args.WorkerID] // zero value for a new worker
		w.addr = args.Addr            // keep resets, update the address
		c.workers[args.WorkerID] = w
	}

	// The worker needs these to name and count the intermediate files.
	reply.NReduce = c.nReduce
	reply.NMap = len(c.mapTasks)
	now := c.now()

	switch {
	case c.jobDone(): // checked first: maps reset after the last reduce finished need no re-run
		reply.Type = ExitTask

	case c.mapsDone < len(c.mapTasks): // map phase: some map task is not done yet
		id, why := c.pickTask(c.mapTasks, &c.mapDurations, now, args.WorkerID)
		if id < 0 {
			reply.Type = WaitTask // all maps taken, some still running
			return nil
		}
		reply.Type = MapTask
		reply.TaskID = id
		reply.FileName = c.mapTasks[id].filename
		reply.Content = c.mapTasks[id].content // already in memory: no disk I/O under c.mu
		reply.Attempt = c.mapTasks[id].attempt
		c.logAssign(MapTask, id, reply.Attempt, args.WorkerID, why)
		c.persist() // the attempt counter moved: on disk before the worker sees it

	case c.reducesDone < len(c.reduceTasks): // reduce phase: only reached once every map is done
		id, why := c.pickTask(c.reduceTasks, &c.reduceDurations, now, args.WorkerID)
		if id < 0 {
			reply.Type = WaitTask // all reduces taken, some still running
			return nil
		}
		reply.Type = ReduceTask
		reply.TaskID = id
		reply.Attempt = c.reduceTasks[id].attempt
		// Every map is done in this phase, so every addr is set.
		reply.MapAddrs = make([]string, len(c.mapTasks))
		for x := range c.mapTasks {
			reply.MapAddrs[x] = c.mapTasks[x].addr
		}
		c.logAssign(ReduceTask, id, reply.Attempt, args.WorkerID, why)
		c.persist() // the attempt counter moved: on disk before the worker sees it

	default: // every task is done (already caught by jobDone)
		reply.Type = ExitTask
	}
	return nil
}

// pickTask: returns the index of an idle or timed-out task and marks it in progress or -1 if there is none.
// Also counts attempt, and records worker as the one running the new attempt.
// If there is neither, it may hand out a speculative copy (a backup) of a slow
// task instead, as decided by speculative. stats holds the completed
// durations of this type of task.
// why says how the task was picked, for the log: "" for an idle task,
// "reassigned after timeout", or "speculative copy".
func (c *Coordinator) pickTask(tasks []task, stats *durations, now time.Time, worker string) (id int, why string) {

	// First try to find an idle task
	for i := range tasks {
		t := &tasks[i] // pointer, so the changes below modify the slice element
		if t.state == idle {
			t.state = inProgress
			t.attempt++
			t.current = run{worker: worker, attempt: t.attempt, startTime: now, lastReportTime: now}
			t.backup = nil
			return i, ""
		}
	}

	// Then try to find a task that is in progress but has timed out: neither
	// its attempt nor its backup has reported for taskTimeout.
	for i := range tasks {
		t := &tasks[i] // pointer, so the changes below modify the slice element
		if t.state == inProgress && now.Sub(t.lastHeard()) > taskTimeout {
			t.attempt++
			t.current = run{worker: worker, attempt: t.attempt, startTime: now, lastReportTime: now} // replaces the late attempt
			t.backup = nil                                                                           // silent too: dropped
			return i, "reassigned after timeout"
		}
	}

	if i := c.speculative(tasks, stats, now, worker); i >= 0 {
		t := &tasks[i]
		t.attempt++
		t.backup = &run{worker: worker, attempt: t.attempt, startTime: now, lastReportTime: now} // current is left untouched
		return i, "speculative copy"
	}
	return -1, ""
}

// speculative returns the task of tasks that should get a backup on worker,
// or -1. Normal variance must never trigger a copy (with no slow or failed
// worker, every task runs once), so a task is a candidate only if it has run
// longer than minSpeculateAfter, than twice the mean duration and than the
// longest duration of the completed tasks of its type; it must also have no
// backup yet and run on another worker. Among the candidates it picks the one
// with the longest estimated time left (LATE). At most speculativeCap backups
// run at once, counted from the tasks themselves, so no counter can drift.
//
// The durations come from the winning attempt only (finish). A straggler that
// was copied and lost never raises the threshold. One that won (it was never
// copied, or it finished before its copy) does, and later stragglers as slow
// as it are then not copied. Accepted: the rule never copies a normal task.
func (c *Coordinator) speculative(tasks []task, stats *durations, now time.Time, worker string) int {
	if !c.speculate || stats.count == 0 || c.backupsRunning() >= c.speculativeCap {
		return -1 // off, nothing to compare with yet, or enough copies running
	}
	threshold := minSpeculateAfter
	// time.Duration(stats.count) is only the type conversion Go requires to
	// divide a Duration (an int64 of nanoseconds): the count is a plain scalar.
	if twiceMean := 2 * stats.sum / time.Duration(stats.count); twiceMean > threshold {
		threshold = twiceMean
	}
	if stats.max > threshold {
		threshold = stats.max
	}

	taskToSpeculate, maxTimeLeft := -1, -1.0
	for i := range tasks {
		t := &tasks[i]
		elapsed := now.Sub(t.current.startTime)
		// Not a candidate if: it is not in progress; it already has a backup;
		// it runs on the asking worker (a copy there would gain nothing); or
		// it has not run longer than the threshold.
		if t.state != inProgress || t.backup != nil || t.current.worker == worker || elapsed <= threshold {
			continue
		}
		if left := timeLeft(t.current.progress, elapsed); left > maxTimeLeft {
			taskToSpeculate, maxTimeLeft = i, left
		}
	}
	return taskToSpeculate
}

// timeLeft is LATE's estimate of an attempt's remaining time, in seconds:
// (1 - progress) / (progress / elapsed). No progress yet counts as the
// longest possible.
func timeLeft(progress float64, elapsed time.Duration) float64 {
	if progress <= 0 {
		return math.Inf(1)
	}
	return (1 - progress) / (progress / elapsed.Seconds())
}

// backupsRunning counts the tasks, of both phases, that have a backup.
func (c *Coordinator) backupsRunning() int {
	n := 0
	for _, tasks := range [][]task{c.mapTasks, c.reduceTasks} {
		for i := range tasks {
			if tasks[i].backup != nil {
				n++
			}
		}
	}
	return n
}

// lastHeard returns when the task's attempts last reported: the newer of the
// current attempt's and the backup's last report.
func (t *task) lastHeard() time.Time {
	if t.backup != nil && t.backup.lastReportTime.After(t.current.lastReportTime) {
		return t.backup.lastReportTime
	}
	return t.current.lastReportTime
}

// runOf returns the attempt of t numbered attempt: the current one or the
// backup, or nil for an attempt that was replaced (a stale one).
func (t *task) runOf(attempt int) *run {
	if attempt < 1 {
		return nil // attempts start at 1: 0 is a task never handed out
	}
	if t.backup != nil && t.backup.attempt == attempt {
		return t.backup
	}
	if t.current.attempt == attempt {
		return &t.current
	}
	return nil
}

// finish is called when task t is reported done by attempt attempt (the
// first report wins). It adds that attempt's duration to stats and drops the
// backup. A report from a replaced attempt is not timed: its start is no
// longer known; nor is a run restored after a restart (2.2), whose start is
// the restart.
func finish(t *task, stats *durations, attempt int, now time.Time) {
	if r := t.runOf(attempt); r != nil && !r.restored { // a restored run's start is the restart
		d := now.Sub(r.startTime)
		stats.count++
		stats.sum += d
		if d > stats.max {
			stats.max = d
		}
	}
	t.backup = nil
}

// logAssign logs one task assignment when MR_VERBOSE=1.
func (c *Coordinator) logAssign(typ TaskType, id, attempt int, worker string, why string) {
	if !c.verbose {
		return
	}
	if why != "" {
		why = " (" + why + ")"
	}
	log.Printf("coordinator: %v %d attempt %d -> worker %s%s", typ, id, attempt, worker, why)
}

// ReportTask is called by a worker that finished a task. Reports for tasks
// that are already done are ignored: they come from a worker that was presumed
// dead but was only slow. That is harmless, because both workers wrote their
// output with an atomic rename, so the files are complete either way.
// A map report also records the address sent in the report as the place
// where that map's output can be fetched. It comes from the report, not from
// c.workers, because in 2.2 a restarted coordinator may receive a report from
// a worker it has never seen. A reduce report carries the task's output,
// which reportReduce stores before the task counts as done.
func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	if args.Type == ReduceTask {
		return c.reportReduce(args) // takes c.mu itself: it writes a file in between
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	switch args.Type {
	case MapTask:
		if args.TaskID < 0 || args.TaskID >= len(c.mapTasks) {
			return nil // invalid id: ignore
		}
		if c.mapTasks[args.TaskID].state != done {
			c.mapTasks[args.TaskID].state = done
			c.mapTasks[args.TaskID].addr = args.Addr // the reporter has the files
			c.mapsDone++
			finish(&c.mapTasks[args.TaskID], &c.mapDurations, args.Attempt, c.now())
			c.persist() // the first report only: duplicates change nothing
		}
	}
	return nil
}

// reportReduce handles a reduce report: it writes args.Output to
// c.outDir/mr-out-Y, then marks the task done, so a done reduce task's output
// always exists on the coordinator (invariant 2 of the 2.1 design doc). The
// file is written outside c.mu, because disk I/O under the lock would block
// every other RPC. Two concurrent reports for the same task both pass the
// first check and both write; that is harmless, because reduce is
// deterministic (same bytes) and the rename is atomic. If the write fails the
// task stays not done and the error goes back to the worker; the task is
// reassigned after the timeout.
func (c *Coordinator) reportReduce(args *ReportTaskArgs) error {
	c.mu.Lock()
	if args.TaskID < 0 || args.TaskID >= len(c.reduceTasks) ||
		c.reduceTasks[args.TaskID].state == done {
		c.mu.Unlock()
		return nil // invalid id, or a late report for a task already done: ignore
	}
	c.mu.Unlock()

	if err := writeOutput(c.outDir, args.TaskID, args.Output); err != nil {
		return fmt.Errorf("storing mr-out-%d: %w", args.TaskID, err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reduceTasks[args.TaskID].state != done { // first report wins, as for maps
		c.reduceTasks[args.TaskID].state = done
		c.reducesDone++
		finish(&c.reduceTasks[args.TaskID], &c.reduceDurations, args.Attempt, c.now())
		c.persist() // after mr-out-Y is stored, before the reply
	}
	return nil
}

// writeOutput writes data to dir/mr-out-y atomically: a temporary file in the
// same directory, then a rename, so nobody sees a partial mr-out-y.
func writeOutput(dir string, y int, data []byte) error {
	tmp, err := os.CreateTemp(dir, "mr-tmp-*") // never matches mr-out*, which test-mr.sh reads
	if err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(dir, fmt.Sprintf("mr-out-%d", y))); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return nil
}

// ReportFetchFailure is called by a reducer that could not fetch the output
// of map MapID from Addr, even after retrying. It follows the event table of
// the 2.1 design doc:
//   - a report from the current attempt of an unfinished reduce task frees
//     that task (the reducer has dropped it), so it does not wait 10 s;
//   - if, in addition, Addr is still the holder of map MapID, the holder's
//     output is lost: every map task done at Addr goes back to idle, so
//     RequestTask hands out maps again before any reduce.
//
// Anything else is stale and changes nothing. An empty Addr never resets
// maps: a reset clears task.addr to "", and "" must never match it.
func (c *Coordinator) ReportFetchFailure(args *ReportFetchFailureArgs, reply *ReportFetchFailureReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if args.ReduceID < 0 || args.ReduceID >= len(c.reduceTasks) ||
		args.MapID < 0 || args.MapID >= len(c.mapTasks) {
		return nil // invalid ids: ignore, as ReportTask does
	}
	c.logf("coordinator: worker %s could not fetch map %d from %s (reduce %d attempt %d)",
		args.WorkerID, args.MapID, args.Addr, args.ReduceID, args.Attempt)
	r := &c.reduceTasks[args.ReduceID]
	if r.state == done || r.runOf(args.Attempt) == nil {
		return nil // stale: that attempt was already replaced, or the task finished
	}
	// From here the report changes the state (the reduce task, and maybe the
	// maps): it is saved before the reply, whichever way the handler returns.
	defer c.persist()
	// The reducer dropped its attempt. If the task has a second attempt
	// running (a backup, 2.3), that one goes on; otherwise the task can be
	// handed out right away.
	switch {
	case r.backup == nil:
		r.state = idle
	case r.backup.attempt == args.Attempt:
		r.backup = nil
	default:
		r.current, r.backup = *r.backup, nil // the original failed: the copy becomes the current attempt
	}

	if args.Addr == "" || args.Addr != c.mapTasks[args.MapID].addr {
		return nil // stale address: map MapID was already reset or redone elsewhere
	}
	n := 0
	for x := range c.mapTasks {
		m := &c.mapTasks[x]
		if m.state == done && m.addr == args.Addr {
			m.state = idle
			m.addr = "" // so a later report with the same Addr cannot reset it again
			m.backup = nil
			c.mapsDone--
			n++
		}
	}
	c.logf("coordinator: reset %d map tasks held at %s", n, args.Addr)

	// Count the reset for the worker at Addr. A dead worker gets no new maps,
	// so a second reset proves it was alive but unreachable by the reducers.
	for id, w := range c.workers {
		if w.addr != args.Addr {
			continue
		}
		w.resets++
		c.workers[id] = w
		if w.resets == 2 {
			log.Printf("coordinator: ERROR: the map output of worker %s (%s) was lost twice, "+
				"but the worker is still alive: reducers cannot reach it. Check that the "+
				"security group (or firewall) allows the worker port, not only the coordinator port.",
				id, args.Addr)
		}
	}
	return nil
}

// logf logs a line only when MR_VERBOSE=1.
func (c *Coordinator) logf(format string, args ...interface{}) {
	if c.verbose {
		log.Printf(format, args...)
	}
}

// ReportTaskProgress is called by a worker every progressInterval while it
// runs a task (2.3). It records the progress and the time of the report in
// the task's current attempt; the timeout counts from the last report. Reports
// for another worker or attempt are stale and ignored, and so are invalid
// ones: a panic here would kill the coordinator (net/rpc does not recover).
func (c *Coordinator) ReportTaskProgress(args *ReportProgressArgs, reply *ReportProgressReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.now()
	var tasks []task
	switch args.Type {
	case MapTask:
		tasks = c.mapTasks
	case ReduceTask:
		tasks = c.reduceTasks
	default:
		return nil // not a task type: ignore
	}
	if args.TaskID < 0 || args.TaskID >= len(tasks) {
		return nil // invalid id: ignore
	}
	task := &tasks[args.TaskID]

	r := task.runOf(args.Attempt) // the current attempt or the backup
	if r == nil || r.worker != args.WorkerID {
		return nil // stale report: the task was reassigned to another worker or attempt
	}

	r.progress = args.Progress
	r.lastReportTime = now
	return nil
}

// start a thread that listens for RPCs from worker.go, on the address
// returned by coordinatorAddr().
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	network, address := coordinatorAddr() // TCP if MR_COORDINATOR is set, else the UNIX socket
	if network == "unix" {
		os.Remove(address) // a socket left by an earlier run would make Listen fail
	}
	l, e := net.Listen(network, address)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
// It returns true only once the job has been done for exitGrace, measured
// from the first call that saw it done, so idle workers get ExitTask before
// the coordinator exits (2.2).
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.jobDone() {
		c.doneSince = time.Time{}
		return false
	}
	now := c.now()
	if c.doneSince.IsZero() {
		c.doneSince = now // the grace starts now
	}
	if now.Sub(c.doneSince) < exitGrace {
		return false
	}
	// Remove the state file now, not when the job was first done: a crash
	// during the grace must restart into "all done", not start over.
	if !c.finished {
		c.finished = true
		c.removeState()
	}
	return true
}

// jobDone reports whether the job is finished; the caller holds c.mu. The
// job's output is the reduce output, so once every reduce task is done the
// job is done, even if a fetch failure reset some map tasks in the meantime
// (re-running them would be useless work). Map tasks count only when there
// are no reduce tasks.
func (c *Coordinator) jobDone() bool {
	if len(c.reduceTasks) > 0 {
		return c.reducesDone == len(c.reduceTasks)
	}
	return c.mapsDone == len(c.mapTasks)
}

func newCoordinator(files []string, nReduce int) *Coordinator {
	c := &Coordinator{
		mapTasks:    make([]task, len(files)),
		reduceTasks: make([]task, nReduce), // all idle: the zero value of taskState
		nReduce:     nReduce,
		now:         time.Now,
		workers:     map[string]workerInfo{},
		verbose:     os.Getenv("MR_VERBOSE") == "1",
		outDir:      ".", // the job's output goes next to mrcoordinator, where test-mr.sh reads it
		// Speculation is on unless MR_SPECULATE=0, which compares with the timeout alone.
		speculate:      os.Getenv("MR_SPECULATE") != "0",
		speculativeCap: 2,
	}

	for i, f := range files {
		c.mapTasks[i].filename = f
	}
	return c
}

// loadInputs reads every input file once, before the server starts, so that
// RequestTask can send a map task's input from memory (no disk I/O under
// c.mu). It is kept out of newCoordinator, which stays I/O-free for the unit
// tests. It returns an error naming the first file it cannot read.
func loadInputs(c *Coordinator) error {
	for i := range c.mapTasks {
		data, err := os.ReadFile(c.mapTasks[i].filename)
		if err != nil {
			return fmt.Errorf("reading input %v: %w", c.mapTasks[i].filename, err)
		}
		c.mapTasks[i].content = data
	}
	return nil
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := newCoordinator(files, nReduce)
	if err := loadInputs(c); err != nil {
		log.Fatalf("coordinator: %v", err) // workers cannot read the inputs themselves
	}
	c.statePath = filepath.Join(c.outDir, stateFileName) // persistence on: off in unit tests
	restoreState(c)                                      // a restarted coordinator continues the job (2.2)
	c.server()
	return c
}

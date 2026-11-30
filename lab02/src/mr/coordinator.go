package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

// taskTimeout: how long the coordinator waits for a task to be reported done
// before it assumes the worker has died and gives the task to another worker.
const taskTimeout = 10 * time.Second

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
	current  run    // the attempt handed out last
	filename string // input file; only used for map tasks
	attempt  int    // how many times a task has been handed out
	addr     string // map only: where the done output can be fetched, set by the map report
}

// run describes one attempt of a task. It is a struct of its own so that 2.3
// can keep several attempts of the same task (speculative copies).
type run struct {
	worker    string    // WorkerID of the worker running this attempt
	startTime time.Time // when the attempt was handed out
}

// workerInfo is what the coordinator knows about one worker, by WorkerID.
type workerInfo struct {
	addr   string // file server address, as last sent in RequestTask
	resets int    // how many times its done maps were reset (always 0 for now)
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
	case c.mapsDone < len(c.mapTasks): // map phase: some map task is not done yet
		id := c.pickTask(c.mapTasks, now, args.WorkerID)
		if id < 0 {
			reply.Type = WaitTask // all maps taken, some still running
			return nil
		}
		reply.Type = MapTask
		reply.TaskID = id
		reply.FileName = c.mapTasks[id].filename
		reply.Attempt = c.mapTasks[id].attempt

	case c.reducesDone < len(c.reduceTasks): // reduce phase: only reached once every map is done
		id := c.pickTask(c.reduceTasks, now, args.WorkerID)
		if id < 0 {
			reply.Type = WaitTask // all reduces taken, some still running
			return nil
		}
		reply.Type = ReduceTask
		reply.TaskID = id
		reply.Attempt = c.reduceTasks[id].attempt

	default: // every task is done
		reply.Type = ExitTask
	}
	return nil
}

// pickTask: returns the index of an idle or timed-out task and marks it in progress or -1 if there is none.
// Also counts attempt, and records worker as the one running the new attempt.
func (c *Coordinator) pickTask(tasks []task, now time.Time, worker string) int {

	for i := range tasks {
		t := &tasks[i] // pointer, so the changes below modify the slice element
		if t.state == idle ||
			(t.state == inProgress && now.Sub(t.current.startTime) > taskTimeout) {
			t.state = inProgress
			t.current = run{worker: worker, startTime: now} // replaces the late attempt, if any
			t.attempt++
			return i
		}
	}
	return -1
}

// ReportTask is called by a worker that finished a task. Reports for tasks
// that are already done are ignored: they come from a worker that was presumed
// dead but was only slow. That is harmless, because both workers wrote their
// output with an atomic rename, so the files are complete either way.
// A map report also records the address sent in the report as the place
// where that map's output can be fetched. It comes from the report, not from
// c.workers, because in 2.2 a restarted coordinator may receive a report from
// a worker it has never seen.
func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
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
		}

	case ReduceTask:
		if args.TaskID < 0 || args.TaskID >= len(c.reduceTasks) {
			return nil
		}
		if c.reduceTasks[args.TaskID].state != done {
			c.reduceTasks[args.TaskID].state = done
			c.reducesDone++
		}
	}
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
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mapsDone == len(c.mapTasks) && c.reducesDone == len(c.reduceTasks)
}

func newCoordinator(files []string, nReduce int) *Coordinator {
	c := &Coordinator{
		mapTasks:    make([]task, len(files)),
		reduceTasks: make([]task, nReduce), // all idle: the zero value of taskState
		nReduce:     nReduce,
		now:         time.Now,
		workers:     map[string]workerInfo{},
	}

	for i, f := range files {
		c.mapTasks[i].filename = f
	}
	return c
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := newCoordinator(files, nReduce)
	c.server()
	return c
}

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
	state     taskState
	startTime time.Time // when the task was last handed out
	filename  string    // input file; only used for map tasks
	attempt   int       // how many times a task has been handed out
}

type Coordinator struct {
	mu          sync.Mutex // protects every field below: each RPC runs in its own goroutine
	mapTasks    []task     // one per input file; the index is the map task number X
	reduceTasks []task     // nReduce of them; the index is the reduce task number Y
	nReduce     int
	mapsDone    int              // number of map tasks in state done
	reducesDone int              // number of reduce tasks in state done
	now         func() time.Time //the clock: time.Now, or a fake clock in tests.
}

// Your code here -- RPC handlers for the worker to call.

// RequestTask is called by a worker that wants work. It hands out a map task
// while the map phase lasts, then a reduce task, and finally ExitTask. When
// every task of the current phase is already taken, it answers WaitTask.
func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// The worker needs these to name and count the intermediate files.
	reply.NReduce = c.nReduce
	reply.NMap = len(c.mapTasks)
	now := c.now()

	switch {
	case c.mapsDone < len(c.mapTasks): // map phase: some map task is not done yet
		id := c.pickTask(c.mapTasks, now)
		if id < 0 {
			reply.Type = WaitTask // all maps taken, some still running
			return nil
		}
		reply.Type = MapTask
		reply.TaskID = id
		reply.FileName = c.mapTasks[id].filename
		reply.Attempt = c.mapTasks[id].attempt

	case c.reducesDone < len(c.reduceTasks): // reduce phase: only reached once every map is done
		id := c.pickTask(c.reduceTasks, now)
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
// Also counts attempt
func (c *Coordinator) pickTask(tasks []task, now time.Time) int {

	for i := range tasks {
		t := &tasks[i] // pointer, so the changes below modify the slice element
		if t.state == idle ||
			(t.state == inProgress && now.Sub(t.startTime) > taskTimeout) {
			t.state = inProgress
			t.startTime = now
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

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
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

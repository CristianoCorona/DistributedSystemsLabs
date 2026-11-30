package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//I like this format better lol
import (
	"os"
	"strconv"
)

// TaskType: what a worker should do next
type TaskType int

// Expected task types for a worker
const (
	WaitTask TaskType = iota // nothing to hand out yet: sleep, then ask again
	MapTask
	ReduceTask
	ExitTask
)

// Stringify a TaskType
func (t TaskType) String() string {
	switch t {
	case MapTask:
		return "MapTask"
	case ReduceTask:
		return "ReduceTask"
	case WaitTask:
		return "WaitTask"
	case ExitTask:
		return "ExitTask"
	default:
		return "TaskType(" + strconv.Itoa(int(t)) + ")"
	}
}

//RequestTask: worker asks the coordinator for work

// RequestTaskArgs identifies the worker asking for work, so the coordinator
// knows who runs each attempt and where its map output can be fetched.
type RequestTaskArgs struct {
	WorkerID string // chosen by the worker at startup: hostname-pid-random
	Addr     string // host:port of the worker's file server; empty until it has one
}

type RequestTaskReply struct {
	Type     TaskType
	TaskID   int    //map task number or reduce task number
	FileName string //for map tasks, the file to read from
	NReduce  int    // number of reduce tasks: how many mr-X-Y files a map task writes
	NMap     int    // number of map tasks: how many mr-X-Y files a reduce task reads
	Attempt  int    // how many times this task has been handed out starting at 1

	// For 2.1, declared but not filled yet: map input is still read from disk
	// and reducers still read local files.
	Content  []byte   // map only: contents of FileName
	MapAddrs []string // reduce only: MapAddrs[X] is the address that serves mr-X-Y
}

//ReportTask: a worker reports the coordinator that it finished a task

// ReportTaskArgs identifies the finished task. Type and TaskID together are
// unique, because map task 3 and reduce task 3 are different tasks.
type ReportTaskArgs struct {
	WorkerID string // the reporting worker: for a map, it now holds the output
	Addr     string // map only: where the reporter serves its files; empty until it has a file server
	Type     TaskType
	TaskID   int
	Attempt  int
	Output   []byte // reduce only: contents of mr-out-Y, stored by the coordinator
}

// ReportTaskReply is empty: the worker only needs to know the call succeeded.
type ReportTaskReply struct{}

//ReportFetchFailure: a reducer could not fetch a map's output (no handler yet)

// ReportFetchFailureArgs says that attempt Attempt of reduce task ReduceID
// could not fetch mr-MapID-ReduceID from the worker at Addr.
// Rule for the handler (merge 2): a report with an empty Addr never resets
// map tasks, because a reset clears task.addr to "" and an empty address
// must never match it.
type ReportFetchFailureArgs struct {
	WorkerID string // the reducer
	ReduceID int
	Attempt  int // the reducer's attempt, so a stale report frees nothing
	MapID    int
	Addr     string // where the reducer tried to fetch from
}

// ReportFetchFailureReply is empty.
type ReportFetchFailureReply struct{}

//FetchIntermediate: a reducer asks a worker for one intermediate file (no server yet)

// FetchIntermediateArgs names the file mr-MapID-ReduceID.
type FetchIntermediateArgs struct {
	MapID    int
	ReduceID int
}

// FetchIntermediateReply carries the file's bytes.
type FetchIntermediateReply struct {
	Data []byte
}

// ReportProgressArgs is used to report the progress of a task.
type ReportProgressArgs struct {
	WorkerID string
	Type     TaskType
	TaskID   int
	Attempt  int
	Progress float64 // 0.0 to 1.0
}

type ReportProgressReply struct{}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}

// coordinatorAddr returns the network and address the coordinator listens on
// and workers dial. If MR_COORDINATOR (host:port) is set, that is TCP, so
// coordinator and workers can run on different machines; otherwise it is the
// UNIX socket of coordinatorSock(), as in the basic part.
func coordinatorAddr() (network, address string) {
	if addr := os.Getenv("MR_COORDINATOR"); addr != "" {
		return "tcp", addr
	}
	return "unix", coordinatorSock()
}

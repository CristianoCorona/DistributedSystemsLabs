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



//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.


//TaskType: what a worker should do next
type TaskType int

//Expected task types for a worker
const (
	NoTask TaskType = iota
	MapTask
	ReduceTask
	WaitTask
	ExitTask
)

//Stringify a TaskType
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
		return "NoTask"
	}
}


//RequestTask: worker asks the coordinator for work

//Args is empty for now, because the coordinator doesn't need to know which worker is requesting a task
//A workerID could be added later 
type RequestTaskArgs struct {}

type RequestTaskReply struct {
	Type TaskType
	TaskID int //map task number or reduce task number 
	FileName string //for map tasks, the file to read from
	NReduce int // number of reduce tasks: how many mr-X-Y files a map task writes
	NMap int // number of map tasks: how many mr-X-Y files a reduce task reads
}

//ReportTask: a worker reports the coordinator that it finished a task 

// ReportTaskArgs identifies the finished task. Type and TaskID together are
// unique, because map task 3 and reduce task 3 are different tasks.
type ReportTaskArgs struct {
	Type TaskType
	TaskID int
}

// ReportTaskReply is empty: the worker only needs to know the call succeeded.
type ReportTaskReply struct{}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}

package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

//ByKey is used to sort key/value pairs by key, copied from mrsequential.go

type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// How long a worker should sleep after a WaitTask before asking again
const waitInterval = 500 * time.Millisecond

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.
	for {
		args := RequestTaskArgs{}
		reply := RequestTaskReply{}

		if !call("Coordinator.RequestTask", &args, &reply) {
			return // if coordinator unreachable, assume job is finished and return
		}

		switch reply.Type {
		case MapTask:
			if err := doMap(reply, mapf); err != nil {
				// Do not report: the coordinator gives the task to another
				// worker after its timeout.
				log.Printf("map task %d failed: %v", reply.TaskID, err)
				continue
			}
			reportTask(MapTask, reply.TaskID)

		case ReduceTask:
			if err := doReduce(reply, reducef); err != nil {
				log.Printf("reduce task %d failed: %v", reply.TaskID, err)
				continue
			}
			reportTask(ReduceTask, reply.TaskID)

		case WaitTask:
			// Nothing to do yet (for example, the last map tasks are still
			// running on other workers): ask again a little later.
			time.Sleep(waitInterval)

		case ExitTask:
			return

		default:
			// NoTask or an unknown value: should not happen. Wait, then retry.
			time.Sleep(waitInterval)
		}
	}
	// CallExample() was here
}

// helper function: removeAll closes and deletes the temporary files of a failed map task.
func removeAll(files []*os.File) {
	for _, f := range files {
		if f != nil {
			f.Close()
			os.Remove(f.Name())
		}
	}
}

func doMap(reply RequestTaskReply, mapf func(string, string) []KeyValue) error {
	content, err := os.ReadFile(reply.FileName)
	if err != nil {
		return fmt.Errorf("reading %v: %w", reply.FileName, err)
	}

	// Pass the file name exactly as received: the indexer app uses it as the
	// document name in its output.
	kva := mapf(reply.FileName, string(content))

	// one temp file and one JSON encoder per reduce bucket.
	tmpFiles := make([]*os.File, reply.NReduce)
	encoders := make([]*json.Encoder, reply.NReduce)

	for y := 0; y < reply.NReduce; y++ {
		// The temporary file is created in the current directory, next to its
		// final name: a rename is only atomic within the same file system.
		f, err := os.CreateTemp(".", "mr-tmp-*")
		if err != nil {
			removeAll(tmpFiles)
			return err
		}
		tmpFiles[y] = f
		encoders[y] = json.NewEncoder(f)

	}

	for _, kv := range kva {
		y := ihash(kv.Key) % reply.NReduce
		if err := encoders[y].Encode(&kv); err != nil {
			removeAll(tmpFiles)
			return err
		}
	}

	// Close every file, then rename it to its final name to mr-X-Y.. Until the rename,
	// nobody can see a partially written intermediate file, even if this
	// worker crashes in the middle.
	for y, f := range tmpFiles {
		if err := f.Close(); err != nil {
			removeAll(tmpFiles)
			return err
		}
		final := fmt.Sprintf("mr-%d-%d", reply.TaskID, y)
		if err := os.Rename(f.Name(), final); err != nil {
			removeAll(tmpFiles)
			return err
		}
	}
	return nil

}

// doReduce runs reduce task reply.TaskID: it reads bucket Y from every map
// task (mr-0-Y ... mr-(NMap-1)-Y), sorts the pairs by key, calls reducef once
// per distinct key, and writes the results to mr-out-Y.
func doReduce(reply RequestTaskReply, reducef func(string, []string) string) error {
	// Read every intermediate key/value pair for this bucket
	var kva []KeyValue
	for x := 0; x < reply.NMap; x++ {
		name := fmt.Sprintf("mr-%d-%d", x, reply.TaskID)
		f, err := os.Open(name)
		if err != nil {
			return fmt.Errorf("opening %v: %w", name, err)
		}
		dec := json.NewDecoder(f)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break // end of file
			}
			kva = append(kva, kv)
		}
		f.Close()
	}

	//then sort

	sort.Sort(ByKey(kva))

	tmp, err := os.CreateTemp(".", "mr-tmp-*")
	if err != nil {
		return err
	}

	// after sorting, for each run of equal keys, collect the values and call reducef once
	// (the same loop as in main/mrsequential.go).
	for i := 0; i < len(kva); {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		output := reducef(kva[i].Key, values)

		// this is the correct format for each line of Reduce output.
		fmt.Fprintf(tmp, "%v %v\n", kva[i].Key, output)

		i = j
	}

	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}

	// Atomic renaming: readers see either no mr-out-Y or the complete one.
	final := fmt.Sprintf("mr-out-%d", reply.TaskID)
	if err := os.Rename(tmp.Name(), final); err != nil {
		os.Remove(tmp.Name())
		return err
	}

	return nil
}

// reportTask tells the coordinator that a task is finished. If the call fails,
// the coordinator has probably exited; the next RequestTask will notice that
// and end the worker.
func reportTask(taskType TaskType, taskID int) {
	args := ReportTaskArgs{Type: taskType, TaskID: taskID}
	reply := ReportTaskReply{}
	call("Coordinator.ReportTask", &args, &reply)
}

// CallExample removed

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		// The coordinator is gone, so return false instead of log.Fatal, so the worker can exit normally.
		return false
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}

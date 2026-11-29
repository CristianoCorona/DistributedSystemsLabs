package mr

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"path/filepath"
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
	//
	dir := "."
	workerID := newWorkerID() // chosen once: every request and report carries it

	for {
		args := RequestTaskArgs{WorkerID: workerID} // Addr stays empty: no file server yet
		reply := RequestTaskReply{}

		if !call("Coordinator.RequestTask", &args, &reply) {
			return // if coordinator unreachable, assume job is finished and return
		}

		switch reply.Type {
		case MapTask:
			if err := doMap(reply, mapf, dir); err != nil {
				// Do not report: the coordinator gives the task to another
				// worker after its timeout.
				log.Printf("map task %d failed: %v", reply.TaskID, err)
				continue
			}
			reportTask(workerID, MapTask, reply.TaskID, reply.Attempt)

		case ReduceTask:
			if err := doReduce(reply, reducef, dir); err != nil {
				log.Printf("reduce task %d failed: %v", reply.TaskID, err)
				continue
			}
			reportTask(workerID, ReduceTask, reply.TaskID, reply.Attempt)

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

// newWorkerID returns an ID for this worker process: hostname-pid-random.
// The worker chooses it itself, so IDs stay unique across machines and
// across coordinator restarts (2.2), with no extra RPC to obtain one.
func newWorkerID() string {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	b := make([]byte, 4)
	rand.Read(b) // tells apart two workers with the same host and a reused pid
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b))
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

// runs reply.TaskID: it reads the input file, calls mapf, and
// splits the resulting pairs into reply.NReduce intermediate files dir/mr-X-Y,
// where X is the map task number and Y the reduce task number.
func doMap(reply RequestTaskReply, mapf func(string, string) []KeyValue, dir string) error {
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
		f, err := os.CreateTemp(dir, "mr-tmp-*")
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
		final := filepath.Join(dir, fmt.Sprintf("mr-%d-%d", reply.TaskID, y))
		if err := os.Rename(f.Name(), final); err != nil {
			removeAll(tmpFiles)
			return err
		}
	}
	return nil

}

// doReduce runs reduce task reply.TaskID: it reads bucket Y from every map
// task (mr-0-Y ... mr-(NMap-1)-Y), sorts the pairs by key, calls reducef once
// per distinct key, and writes the results to dir/mr-out-Y.
func doReduce(reply RequestTaskReply, reducef func(string, []string) string, dir string) error {
	// Read every intermediate key/value pair for this bucket
	var kva []KeyValue
	for x := 0; x < reply.NMap; x++ {
		name := filepath.Join(dir, fmt.Sprintf("mr-%d-%d", x, reply.TaskID))
		f, err := reduceHelper(name)
		if err != nil {
			return fmt.Errorf("opening %v: %w", name, err)
		}

		kva = append(kva, f...)
	}

	//then sort

	sort.Sort(ByKey(kva))

	tmp, err := os.CreateTemp(dir, "mr-tmp-*")
	if err != nil {
		return err
	}

	// Until the rename succeeds, an error anywhere removes the temporary file.
	success := false
	defer func() {
		if !success {
			tmp.Close()
			os.Remove(tmp.Name())
		}
	}()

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

		if _, err := fmt.Fprintf(tmp, "%v %v\n", kva[i].Key, output); err != nil {
			return fmt.Errorf("writing output: %w", err)
		}

		i = j
	}

	if err := tmp.Close(); err != nil {
		return err
	}

	// Atomic renaming: readers see either no mr-out-Y or the complete one.
	final := filepath.Join(dir, fmt.Sprintf("mr-out-%d", reply.TaskID))
	if err := os.Rename(tmp.Name(), final); err != nil {
		return err
	}

	success = true
	return nil
}

// helper for doReduce
// reads every key/value pair from one intermediate file. Unlike
// stopping at the first decode error, it tells the normal end of the file
// (io.EOF) apart from a corrupt file, which would otherwise drop data silently.
func reduceHelper(name string) ([]KeyValue, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var kva []KeyValue
	dec := json.NewDecoder(f)
	for {
		var kv KeyValue
		err := dec.Decode(&kv)
		if err == io.EOF {
			return kva, nil // end of file: everything was read
		}
		if err != nil {
			return nil, fmt.Errorf("decoding %v: %w", name, err)
		}
		kva = append(kva, kv)
	}
}

// reportTask tells the coordinator that a task is finished, and which worker
// finished it. If the call fails, the coordinator has probably exited; the
// next RequestTask will notice that and end the worker.
func reportTask(workerID string, taskType TaskType, taskID int, attempt int) {
	// Addr stays empty, as in RequestTask: no file server yet.
	args := ReportTaskArgs{WorkerID: workerID, Type: taskType, TaskID: taskID, Attempt: attempt}
	reply := ReportTaskReply{}
	call("Coordinator.ReportTask", &args, &reply)
}

// CallExample removed

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
// The coordinator's address comes from coordinatorAddr(): TCP if
// MR_COORDINATOR is set, else the UNIX socket.
func call(rpcname string, args interface{}, reply interface{}) bool {
	network, address := coordinatorAddr()
	c, err := rpc.DialHTTP(network, address)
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

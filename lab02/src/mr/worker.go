package mr

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"syscall"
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

// coordinatorWait: how long a worker keeps retrying a call to a coordinator
// it cannot reach before giving up (2.2). An unreachable coordinator may be
// restarting, so it no longer means "the job is done": the worker exits
// normally only on ExitTask. A variable, so tests can shorten it.
var coordinatorWait = 30 * time.Second

// retryInterval: how long a worker waits between two tries of a call to an
// unreachable coordinator.
const retryInterval = 500 * time.Millisecond

// errUnreachable is returned by callRetry when the coordinator could not be
// reached for coordinatorWait.
var errUnreachable = errors.New("coordinator unreachable")

// logRetries: log when the coordinator becomes unreachable and reachable
// again; set from MR_VERBOSE by Worker.
var logRetries bool

// progressInterval: how often a worker reports the progress of its current
// task to the coordinator (2.3). A variable, so tests can shorten it.
var progressInterval = time.Second

// Fetching an intermediate file from another worker: fetchAttempts tries,
// fetchRetryDelay apart (3 tries over about 2 s), so a brief network error
// does not make the coordinator re-execute map tasks. Each try gives up
// after fetchDialTimeout to connect and fetchCallTimeout in total, so a
// silently dropped connection (a closed AWS port) cannot hang the reducer.
const (
	fetchAttempts    = 3
	fetchRetryDelay  = time.Second
	fetchDialTimeout = time.Second
	fetchCallTimeout = 10 * time.Second
)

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
	dir := os.Getenv("MR_DATA_DIR") // where this worker keeps its files
	if dir == "" {
		dir = "."
	}
	listenAddr := os.Getenv("MR_WORKER_ADDR")
	if listenAddr == "" {
		listenAddr = "127.0.0.1:0" // any free port on this machine
	}
	workerID := newWorkerID() // chosen once: every request and report carries it
	// MR_VERBOSE=1: log local fallbacks, as the coordinator logs resets.
	verbose := os.Getenv("MR_VERBOSE") == "1"
	slow := slowdown() // MR_SLOW: make this worker a straggler, to demonstrate speculation (2.3)
	logRetries = verbose

	// The file server always runs, also in basic mode, so test-mr.sh uses the
	// same fetch path as a multi-machine run.
	l, err := startFileServer(listenAddr, dir)
	if err != nil {
		log.Fatalf("worker: file server on %v: %v", listenAddr, err)
	}
	// l is never closed: it serves files until the process exits, and closing
	// it would only make srv.Accept log an error on the way out.
	network, address := coordinatorAddr()
	if err := checkAdvertised(network, address, l.Addr()); err != nil {
		log.Fatalf("worker: %v", err)
	}
	addr := l.Addr().String() // the address actually bound: never port 0

	for {
		args := RequestTaskArgs{WorkerID: workerID, Addr: addr}
		reply := RequestTaskReply{}

		if err := callRetry("Coordinator.RequestTask", &args, &reply); err != nil {
			giveUp() // unreachable for coordinatorWait: not "job done", which only ExitTask says
			return
		}

		switch reply.Type {
		case MapTask:
			p := startProgressReporter(progressArgs(workerID, reply), sendProgress)
			err := doMap(reply, mapf, dir, slowAt(p.set, 0.5, slow)) // slowed once mapf has returned
			p.stop()
			if err != nil {
				// Do not report: the coordinator gives the task to another
				// worker after its timeout.
				log.Printf("map task %d failed: %v", reply.TaskID, err)
				continue
			}
			if verbose {
				log.Printf("map task %d finished", reply.TaskID)
			}
			if err := reportTask(workerID, addr, MapTask, reply.TaskID, reply.Attempt, nil); errors.Is(err, errUnreachable) {
				giveUp()
				return
			}

		case ReduceTask:
			fetch := func(x, y int) ([]byte, error) { return fetchOrLocal(reply.MapAddrs, x, y, dir, verbose) }
			p := startProgressReporter(progressArgs(workerID, reply), sendProgress)
			err := doReduce(reply, reducef, dir, fetch, slowAt(p.set, 2.0/3.0, slow)) // slowed after the sort
			p.stop()
			if err != nil {
				log.Printf("reduce task %d failed: %v", reply.TaskID, err)
				var fe *fetchError
				if errors.As(err, &fe) {
					// Tell the coordinator, then drop the task without reporting it.
					if err := reportFetchFailure(workerID, reply.TaskID, reply.Attempt, fe.mapID, fe.addr); errors.Is(err, errUnreachable) {
						giveUp()
						return
					}
				}
				continue
			}
			// The output goes to the coordinator with the report: the job's
			// result must not stay on this machine.
			output, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("mr-out-%d", reply.TaskID)))
			if err != nil {
				log.Printf("reduce task %d: reading its output: %v", reply.TaskID, err)
				continue // not reported: reassigned after the timeout
			}
			if verbose {
				log.Printf("reduce task %d finished", reply.TaskID)
			}
			if err := reportTask(workerID, addr, ReduceTask, reply.TaskID, reply.Attempt, output); errors.Is(err, errUnreachable) {
				giveUp()
				return
			}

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

// runs reply.TaskID: it calls mapf on the input sent by the coordinator
// (reply.Content), and
// splits the resulting pairs into reply.NReduce intermediate files dir/mr-X-Y,
// where X is the map task number and Y the reduce task number.
// setProgress receives the task's progress: 0 while mapf runs (a black box),
// 0.5 when it returns, then up to 1 while the pairs are written.
func doMap(reply RequestTaskReply, mapf func(string, string) []KeyValue, dir string, setProgress func(float64)) error {
	// Pass the file name exactly as received: the indexer app uses it as the
	// document name in its output. The file itself may not exist on this machine.
	kva := mapf(reply.FileName, string(reply.Content))
	setProgress(0.5)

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

	for i, kv := range kva {
		y := ihash(kv.Key) % reply.NReduce
		if err := encoders[y].Encode(&kv); err != nil {
			removeAll(tmpFiles)
			return err
		}

		setProgress(0.5 + 0.5*float64(i+1)/float64(len(kva))) // writing the pairs is the second half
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

// doReduce runs reduce task reply.TaskID: it gets bucket Y from every map
// task (mr-0-Y ... mr-(NMap-1)-Y) through fetch, sorts the pairs by key, calls
// reducef once per distinct key, and writes the results to dir/mr-out-Y.
// fetch(x, y) returns the bytes of mr-x-y: the worker fetches them over RPC,
// tests read local files. setProgress receives the task's progress: fetching,
// sorting and reducing count for one third each.
func doReduce(reply RequestTaskReply, reducef func(string, []string) string, dir string,
	fetch func(x, y int) ([]byte, error), setProgress func(float64)) error {
	// Read every intermediate key/value pair for this bucket
	var kva []KeyValue
	for x := 0; x < reply.NMap; x++ {
		name := fmt.Sprintf("mr-%d-%d", x, reply.TaskID)
		data, err := fetch(x, reply.TaskID)
		if err != nil {
			return fmt.Errorf("fetching %v: %w", name, err)
		}
		f, err := decodeIntermediate(bytes.NewReader(data), name)
		if err != nil {
			return err
		}

		kva = append(kva, f...)

		setProgress(float64(x+1) / float64(reply.NMap) / 3) // fetching is the first third
	}

	//then sort

	sort.Sort(ByKey(kva))

	setProgress(2.0 / 3.0) // sorting is the second third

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

		setProgress(2.0/3.0 + float64(i)/float64(len(kva))/3) // reducing is the last third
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

// helper for tests
// reads every key/value pair from one intermediate file on disk, with
// decodeIntermediate.
func reduceHelper(name string) ([]KeyValue, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return decodeIntermediate(f, name)
}

// helper for doReduce
// reads every key/value pair from the contents of one intermediate file
// (name is only used in errors). Unlike
// stopping at the first decode error, it tells the normal end of the file
// (io.EOF) apart from a corrupt file, which would otherwise drop data silently.
func decodeIntermediate(r io.Reader, name string) ([]KeyValue, error) {
	var kva []KeyValue
	dec := json.NewDecoder(r)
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

// reportTask tells the coordinator that a task is finished, which worker
// finished it, and where that worker serves its files (addr). For a reduce
// task, output is the contents of mr-out-Y, which the coordinator stores (nil
// for a map task). The report is retried while the coordinator is
// unreachable, because a lost report would lose finished work; reports are
// idempotent (the first one wins). An error from the coordinator itself (it
// could not store the output) is logged, and the task is left to the timeout.
// The returned error is errUnreachable if the coordinator stayed unreachable.
func reportTask(workerID, addr string, taskType TaskType, taskID int, attempt int, output []byte) error {
	args := ReportTaskArgs{WorkerID: workerID, Addr: addr, Type: taskType, TaskID: taskID, Attempt: attempt, Output: output}
	err := callRetry("Coordinator.ReportTask", &args, &ReportTaskReply{})
	if err != nil && !errors.Is(err, errUnreachable) {
		log.Printf("worker: report of %v %d refused: %v (left to the timeout)", taskType, taskID, err)
	}
	return err
}

// slowdown returns how long MR_SLOW (a duration such as "20s") asks this
// worker to sleep in each task, or 0 if it is unset or invalid (an invalid
// value is logged). The assignment asks to slow down a worker on purpose to
// compare speculation with the timeout; this is done in our worker, not in a
// plugin, because the plugins belong to the lab and must not change.
func slowdown() time.Duration {
	v := os.Getenv("MR_SLOW")
	if v == "" {
		return 0
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		log.Printf("worker: ignoring MR_SLOW=%q: not a duration such as 20s", v)
		return 0
	}
	return d
}

// slowAt wraps a progress setter so that the task sleeps for d the first time
// its progress reaches at (if d > 0). The sleep happens inside the task,
// while the progress reporter keeps sending reports, so the worker looks
// alive but slow: a straggler, not a crashed worker. doMap and doReduce keep
// their signatures: they only see a setter.
func slowAt(set func(float64), at float64, d time.Duration) func(float64) {
	if d <= 0 {
		return set
	}
	slept := false
	return func(v float64) {
		set(v)
		if !slept && v >= at {
			slept = true // once per task: the wrapper is made for each task
			time.Sleep(d)
		}
	}
}

// progressArgs returns the ReportTaskProgress arguments for the task in reply,
// without the progress value, which the reporter fills in.
func progressArgs(workerID string, reply RequestTaskReply) ReportProgressArgs {
	return ReportProgressArgs{WorkerID: workerID, Type: reply.Type, TaskID: reply.TaskID, Attempt: reply.Attempt}
}

// sendProgress sends one progress report to the coordinator. It is tried
// once: a failed call is ignored, because the next one comes a
// progressInterval later.
func sendProgress(args ReportProgressArgs) {
	callOnce("Coordinator.ReportTaskProgress", &args, &ReportProgressReply{})
}

// progressReporter sends the progress of one running task to the coordinator
// every progressInterval, from its own goroutine, so the task code only
// records the latest value (set) and never waits for an RPC.
type progressReporter struct {
	mu    sync.Mutex
	value float64       // latest progress, 0 to 1; protected by mu
	quit  chan struct{} // closed by stop
	done  chan struct{} // closed when the goroutine has returned
}

// startProgressReporter starts the goroutine that calls send with args and
// the latest progress every progressInterval, until stop is called.
func startProgressReporter(args ReportProgressArgs, send func(ReportProgressArgs)) *progressReporter {
	p := &progressReporter{quit: make(chan struct{}), done: make(chan struct{})}
	interval := progressInterval // read once: tests may change it between tasks
	go func() {
		defer close(p.done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-p.quit:
				return
			case <-ticker.C:
				p.mu.Lock()
				args.Progress = p.value
				p.mu.Unlock()
				send(args) // outside mu: set never waits for the RPC
			}
		}
	}()
	return p
}

// set records the task's latest progress; the next report sends it.
func (p *progressReporter) set(v float64) {
	p.mu.Lock()
	p.value = v
	p.mu.Unlock()
}

// stop ends the reports and waits for the goroutine, so no report for this
// task is sent after the task's own report.
func (p *progressReporter) stop() {
	close(p.quit)
	<-p.done
}

// reportFetchFailure tells the coordinator that attempt attempt of reduce
// task reduceID could not fetch map mapID from addr. Like reportTask, it is
// retried while the coordinator is unreachable, and an error from the
// coordinator itself is logged; it returns errUnreachable if the coordinator
// stayed unreachable.
func reportFetchFailure(workerID string, reduceID, attempt, mapID int, addr string) error {
	args := ReportFetchFailureArgs{WorkerID: workerID, ReduceID: reduceID, Attempt: attempt, MapID: mapID, Addr: addr}
	err := callRetry("Coordinator.ReportFetchFailure", &args, &ReportFetchFailureReply{})
	if err != nil && !errors.Is(err, errUnreachable) {
		log.Printf("worker: fetch failure report refused: %v", err)
	}
	return err
}

// fileServer serves this worker's intermediate files to reducers.
type fileServer struct {
	dir string // MR_DATA_DIR: where doMap wrote the files
}

// FetchIntermediate returns the bytes of mr-MapID-ReduceID. Any error,
// including a missing file, goes back to the caller.
func (s *fileServer) FetchIntermediate(args *FetchIntermediateArgs, reply *FetchIntermediateReply) error {
	data, err := os.ReadFile(filepath.Join(s.dir, fmt.Sprintf("mr-%d-%d", args.MapID, args.ReduceID)))
	if err != nil {
		return err
	}
	reply.Data = data
	return nil
}

// startFileServer listens on listenAddr (TCP) and serves Worker.FetchIntermediate
// for the files in dir. It uses its own rpc.Server, not the default one the
// coordinator registers on, so both can live in one process (unit tests).
func startFileServer(listenAddr, dir string) (net.Listener, error) {
	srv := rpc.NewServer()
	if err := srv.RegisterName("Worker", &fileServer{dir: dir}); err != nil {
		return nil, err
	}
	l, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, err
	}
	go srv.Accept(l) // returns when l is closed
	return l, nil
}

// checkAdvertised refuses an advertised address that other machines cannot
// reach: when the coordinator is on another machine (a non-loopback TCP
// MR_COORDINATOR), the worker must not advertise a loopback or unspecified
// (0.0.0.0, ::) address, or reducers would dial their own machine.
func checkAdvertised(coordNetwork, coordAddr string, advertised net.Addr) error {
	if coordNetwork != "tcp" {
		return nil // UNIX socket: everything runs on this machine
	}
	host, _, err := net.SplitHostPort(coordAddr)
	if err != nil || isLocalHost(host) {
		return nil // a malformed address fails later, when the worker dials it
	}
	tcp, ok := advertised.(*net.TCPAddr)
	if ok && (tcp.IP.IsLoopback() || tcp.IP.IsUnspecified()) {
		return fmt.Errorf("MR_COORDINATOR=%v is on another machine, but this worker would "+
			"advertise %v, which other machines cannot reach: set MR_WORKER_ADDR to this "+
			"machine's private IP and a port, for example 10.0.0.12:7001", coordAddr, advertised)
	}
	return nil
}

// isLocalHost reports whether host names this machine: "localhost", a
// loopback IP, or empty (as in ":7777").
func isLocalHost(host string) bool {
	if host == "" || host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// fetchError is returned when mr-mapID-Y cannot be fetched from addr: the
// worker loop turns it into a ReportFetchFailure.
type fetchError struct {
	mapID int
	addr  string
	err   error // the last attempt's error
}

func (e *fetchError) Error() string {
	return fmt.Sprintf("map %d from %q: %v", e.mapID, e.addr, e.err)
}

func (e *fetchError) Unwrap() error { return e.err }

// fetchOrLocal fetches mr-x-y from mapAddrs[x]; only if that fails does it
// use the copy in this worker's own dir, if there is one (this worker ran
// map x, or dir is shared as in test-mr.sh). Any copy is correct: map is
// deterministic and files are renamed atomically, provided dir started empty
// (no files from an earlier job). Fetching first keeps the fetch path in use
// in every mode. Without a local copy it returns the *fetchError to report.
func fetchOrLocal(mapAddrs []string, x, y int, dir string, verbose bool) ([]byte, error) {
	data, err := fetchWithRetry(mapAddrs, x, y)
	if err == nil {
		return data, nil
	}
	local, lerr := os.ReadFile(filepath.Join(dir, fmt.Sprintf("mr-%d-%d", x, y)))
	if lerr != nil {
		return nil, err // no local copy: the fetch failure stands
	}
	if verbose {
		log.Printf("worker: %v; using the local copy of mr-%d-%d", err, x, y)
	}
	return local, nil
}

// fetchWithRetry fetches mr-x-y from mapAddrs[x], trying fetchAttempts
// times, and returns a *fetchError if every try fails. A refused connection
// is not retried: nobody listens on that port (the worker is gone).
func fetchWithRetry(mapAddrs []string, x, y int) ([]byte, error) {
	if x >= len(mapAddrs) {
		return nil, &fetchError{mapID: x, err: errors.New("no address for this map task")}
	}
	var err error
	for i := 0; i < fetchAttempts; i++ {
		if i > 0 {
			time.Sleep(fetchRetryDelay)
		}
		var data []byte
		if data, err = fetchIntermediate(mapAddrs[x], x, y); err == nil {
			return data, nil
		}
		if errors.Is(err, syscall.ECONNREFUSED) {
			break // retrying cannot help
		}
	}
	return nil, &fetchError{mapID: x, addr: mapAddrs[x], err: err}
}

// fetchIntermediate makes one Worker.FetchIntermediate call to addr, with a
// timeout on the connection and on the whole call.
func fetchIntermediate(addr string, x, y int) ([]byte, error) {
	conn, err := net.DialTimeout("tcp", addr, fetchDialTimeout)
	if err != nil {
		return nil, err
	}
	conn.SetDeadline(time.Now().Add(fetchCallTimeout)) // a call that stalls fails instead of hanging
	client := rpc.NewClient(conn)
	defer client.Close()

	reply := FetchIntermediateReply{}
	if err := client.Call("Worker.FetchIntermediate", &FetchIntermediateArgs{MapID: x, ReduceID: y}, &reply); err != nil {
		return nil, err
	}
	return reply.Data, nil
}

// CallExample removed

// giveUp logs why the worker stops: the coordinator stayed unreachable for
// coordinatorWait. It is not "the job is done", which only ExitTask says.
func giveUp() {
	log.Printf("worker: coordinator unreachable for %d s, giving up", int(coordinatorWait/time.Second))
}

// callRetry sends an RPC request to the coordinator and waits for the
// response, retrying while the coordinator cannot be reached (a failed dial,
// or a connection reset or closed in the middle of the call): every
// retryInterval, until coordinatorWait has passed since the first failure.
// Then it returns an error wrapping errUnreachable. The coordinator may be
// restarting (2.2), so an unreachable coordinator is not the end of the job.
// An error returned by the handler itself (rpc.ServerError) is returned at
// once: retrying would get the same answer. reply is set to its zero value
// before every try, because net/rpc may leave fields of an earlier reply.
func callRetry(rpcname string, args interface{}, reply interface{}) error {
	var firstFailure time.Time
	for {
		zero(reply)
		err := callOnce(rpcname, args, reply)
		if err == nil {
			if !firstFailure.IsZero() && logRetries {
				log.Printf("worker: coordinator reachable again after %v", time.Since(firstFailure).Round(time.Millisecond))
			}
			return nil
		}
		var serverErr rpc.ServerError
		if errors.As(err, &serverErr) {
			return err // the coordinator answered: not a connection problem
		}
		if firstFailure.IsZero() {
			firstFailure = time.Now()
			if logRetries {
				log.Printf("worker: coordinator unreachable (%v), retrying for up to %v", err, coordinatorWait)
			}
		}
		if time.Since(firstFailure) >= coordinatorWait {
			return fmt.Errorf("%w for %v: %v", errUnreachable, coordinatorWait, err)
		}
		time.Sleep(retryInterval)
	}
}

// zero sets the value reply points to to its zero value.
func zero(reply interface{}) {
	v := reflect.ValueOf(reply).Elem()
	v.Set(reflect.Zero(v.Type()))
}

// callOnce sends one RPC request to the coordinator and waits for the
// response. The coordinator's address comes from coordinatorAddr(): TCP if
// MR_COORDINATOR is set, else the UNIX socket.
func callOnce(rpcname string, args interface{}, reply interface{}) error {
	network, address := coordinatorAddr()
	c, err := rpc.DialHTTP(network, address)
	if err != nil {
		return err
	}
	defer c.Close()
	return c.Call(rpcname, args, reply)
}

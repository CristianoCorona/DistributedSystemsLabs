package mr

//
// Unit tests for the worker's map and reduce code.
//
// Every test works in its own temporary directory (t.TempDir), which Go
// deletes automatically when the test ends.
//

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// wordMap is a tiny Map function for tests: it emits (word, "1") for every
// whitespace-separated word, like the word-count application does.
func wordMap(filename string, contents string) []KeyValue {
	var kva []KeyValue
	for _, w := range strings.Fields(contents) {
		kva = append(kva, KeyValue{Key: w, Value: "1"})
	}
	return kva
}

// countReduce is a tiny Reduce function for tests: it returns how many
// values a key has, like the word-count application does.
func countReduce(key string, values []string) string {
	return strconv.Itoa(len(values))
}

// intermediateName returns the name doMap gives the file of map task x for
// reduce task y: mr-X-Y.
func intermediateName(x, y int) string {
	return fmt.Sprintf("mr-%d-%d", x, y)
}

// mustReadIntermediate decodes one mr-X-Y file with the production reader
// (reduceHelper) and fails the test if the file is missing or corrupted.
func mustReadIntermediate(t *testing.T, path string) []KeyValue {
	t.Helper()
	kva, err := reduceHelper(path)
	if err != nil {
		t.Fatalf("reduceHelper(%s): %v", path, err)
	}
	return kva
}

// listDir returns the names of the files in dir.
func listDir(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// noTempFiles fails the test if a temporary file (mr-tmp-*) is left in dir.
func noTempFiles(t *testing.T, dir string) {
	t.Helper()
	for _, name := range listDir(t, dir) {
		if strings.HasPrefix(name, "mr-tmp-") {
			t.Errorf("temporary file left behind: %s", name)
		}
	}
}

// readOrEmpty returns the contents of path, or "" if it does not exist.
func readOrEmpty(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// withContent returns reply with Content set to the contents of
// reply.FileName, as the coordinator's loadInputs would send it.
func withContent(t *testing.T, reply RequestTaskReply) RequestTaskReply {
	t.Helper()
	data, err := os.ReadFile(reply.FileName)
	if err != nil {
		t.Fatal(err)
	}
	reply.Content = data
	return reply
}

// noProgress is a progress setter for tests that do not check progress.
func noProgress(float64) {}

// localFetch returns a fetch function for doReduce that reads mr-x-y from
// dir, standing in for the RPC to the worker that holds the file.
func localFetch(dir string) func(x, y int) ([]byte, error) {
	return func(x, y int) ([]byte, error) {
		return os.ReadFile(filepath.Join(dir, intermediateName(x, y)))
	}
}

// TestDoMapPartitionsByKey checks the core map-side properties: one file per
// reduce task (even if empty), every key in the bucket chosen by ihash, no
// pair lost, and no temporary file left behind.
func TestDoMapPartitionsByKey(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "input.txt")
	if err := os.WriteFile(input, []byte("a b c a d e f g"), 0o644); err != nil {
		t.Fatal(err)
	}

	const nReduce = 5
	reply := RequestTaskReply{Type: MapTask, TaskID: 4, FileName: input, NReduce: nReduce}
	if err := doMap(withContent(t, reply), wordMap, dir, noProgress); err != nil {
		t.Fatalf("doMap: %v", err)
	}

	total := 0
	for y := 0; y < nReduce; y++ {
		path := filepath.Join(dir, intermediateName(4, y)) // mr-4-y
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("file for reduce task %d missing: %v", y, err)
		}
		for _, kv := range mustReadIntermediate(t, path) {
			if got := ihash(kv.Key) % nReduce; got != y {
				t.Errorf("key %q found in bucket %d, belongs to bucket %d", kv.Key, y, got)
			}
			total++
		}
	}
	if total != 8 {
		t.Errorf("read back %d pairs, want 8", total)
	}
	noTempFiles(t, dir)
}

// TestDoMapCreatesEmptyFiles checks that buckets with no keys still get their
// (empty) file: with a single key, all buckets but one are empty.
func TestDoMapCreatesEmptyFiles(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "input.txt")
	if err := os.WriteFile(input, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	const nReduce = 4
	reply := RequestTaskReply{Type: MapTask, TaskID: 0, FileName: input, NReduce: nReduce}
	if err := doMap(withContent(t, reply), wordMap, dir, noProgress); err != nil {
		t.Fatalf("doMap: %v", err)
	}
	for y := 0; y < nReduce; y++ {
		if _, err := os.Stat(filepath.Join(dir, intermediateName(0, y))); err != nil {
			t.Errorf("file for reduce task %d missing: %v", y, err)
		}
	}
}

// TestDoMapReplacesEarlierAttempt checks that a re-executed map task
// replaces the files of an earlier attempt instead of adding to them.
func TestDoMapReplacesEarlierAttempt(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "input.txt")
	if err := os.WriteFile(input, []byte("a b c"), 0o644); err != nil {
		t.Fatal(err)
	}
	reply := RequestTaskReply{Type: MapTask, TaskID: 0, FileName: input, NReduce: 1}
	for attempt := 1; attempt <= 2; attempt++ {
		if err := doMap(withContent(t, reply), wordMap, dir, noProgress); err != nil {
			t.Fatalf("attempt %d: %v", attempt, err)
		}
	}
	if kva := mustReadIntermediate(t, filepath.Join(dir, intermediateName(0, 0))); len(kva) != 3 {
		t.Fatalf("after two attempts mr-0-0 holds %d pairs, want 3", len(kva))
	}
	noTempFiles(t, dir)
}

// TestDoReduceGroupsAndCounts runs two map tasks and then every reduce task,
// and checks the final output: one "key value" line per distinct key, each
// key in exactly one mr-out file, with the right count.
func TestDoReduceGroupsAndCounts(t *testing.T) {
	dir := t.TempDir()
	inputs := []string{"a b a c", "b a d"} // a:3 b:2 c:1 d:1
	want := map[string]string{"a": "3", "b": "2", "c": "1", "d": "1"}
	const nReduce = 3

	// Map phase: map task x reads input x.
	for x, text := range inputs {
		path := filepath.Join(dir, "input"+strconv.Itoa(x)+".txt")
		if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
		reply := RequestTaskReply{Type: MapTask, TaskID: x, FileName: path, NReduce: nReduce}
		if err := doMap(withContent(t, reply), wordMap, dir, noProgress); err != nil {
			t.Fatalf("doMap %d: %v", x, err)
		}
	}

	// Reduce phase, then read back every output line.
	got := map[string]string{}
	for y := 0; y < nReduce; y++ {
		reply := RequestTaskReply{Type: ReduceTask, TaskID: y, NMap: len(inputs)}
		if err := doReduce(reply, countReduce, dir, localFetch(dir), noProgress); err != nil {
			t.Fatalf("doReduce %d: %v", y, err)
		}
		out := readOrEmpty(t, filepath.Join(dir, "mr-out-"+strconv.Itoa(y)))
		for _, line := range strings.Split(strings.TrimSuffix(out, "\n"), "\n") {
			if line == "" {
				continue // an empty output file
			}
			fields := strings.Split(line, " ") // the required "%v %v" format
			if len(fields) != 2 {
				t.Fatalf("mr-out-%d: malformed line %q", y, line)
			}
			if _, dup := got[fields[0]]; dup {
				t.Fatalf("key %q appears more than once", fields[0])
			}
			got[fields[0]] = fields[1]
		}
	}

	if len(got) != len(want) {
		t.Fatalf("got %d keys %v, want %v", len(got), got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("key %q: got count %q, want %q", k, got[k], v)
		}
	}
	noTempFiles(t, dir)
}

// TestDoReduceMissingIntermediate checks that a reduce task whose input is
// incomplete fails instead of producing a partial result.
func TestDoReduceMissingIntermediate(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "input.txt")
	if err := os.WriteFile(input, []byte("a b"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Only map task 0 runs, but the reduce task expects two map tasks.
	if err := doMap(withContent(t, RequestTaskReply{Type: MapTask, TaskID: 0, FileName: input, NReduce: 1}), wordMap, dir, noProgress); err != nil {
		t.Fatal(err)
	}
	err := doReduce(RequestTaskReply{Type: ReduceTask, TaskID: 0, NMap: 2}, countReduce, dir, localFetch(dir), noProgress)
	if err == nil {
		t.Fatal("doReduce with a missing mr-1-0: want an error, got nil")
	}
	if got := readOrEmpty(t, filepath.Join(dir, "mr-out-0")); got != "" {
		t.Fatalf("mr-out-0 written despite the error: %q", got)
	}
	noTempFiles(t, dir)
}

// TestDoReduceFailureKeepsOldOutput checks that a failed reduce attempt does
// not damage the output of an earlier successful attempt.
func TestDoReduceFailureKeepsOldOutput(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "mr-out-0"), []byte("good output\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// No intermediate files at all: the reduce task must fail.
	if err := doReduce(RequestTaskReply{Type: ReduceTask, TaskID: 0, NMap: 1}, countReduce, dir, localFetch(dir), noProgress); err == nil {
		t.Fatal("want an error, got nil")
	}
	if got := readOrEmpty(t, filepath.Join(dir, "mr-out-0")); got != "good output\n" {
		t.Fatalf("old output changed to %q", got)
	}
}

// TestReduceHelperCorrupted checks that a damaged file is an error, not
// silently treated as a shorter file.
func TestReduceHelperCorrupted(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mr-0-0")
	data := `{"Key":"a","Value":"1"}` + "\n" + `{"Key":"b","Va` // truncated object
	if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := reduceHelper(path); err == nil {
		t.Fatal("reduceHelper on a truncated file: want an error, got nil")
	}
}

// blockName makes dir/name a non-empty directory, so that renaming a file
// onto that name fails. Tests use it to make a task fail after its
// temporary files exist, which is the path where cleanup matters.
func blockName(t *testing.T, dir, name string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, name, "x"), 0o755); err != nil {
		t.Fatal(err)
	}
}

// TestDoMapFailureKeepsOldOutput checks two properties of a map attempt
// that fails half-way (here: the rename of mr-0-1 fails):
// the output of an earlier attempt (mr-0-0) is not damaged, and no
// temporary file is left behind.
func TestDoMapFailureKeepsOldOutput(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "input.txt")
	if err := os.WriteFile(input, []byte("a b c d e f g h"), 0o644); err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(dir, intermediateName(0, 0))
	if err := os.WriteFile(old, []byte("old attempt\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	blockName(t, dir, intermediateName(0, 1))

	reply := RequestTaskReply{Type: MapTask, TaskID: 0, FileName: input, NReduce: 2}
	if err := doMap(withContent(t, reply), wordMap, dir, noProgress); err == nil {
		t.Fatal("doMap with a blocked output name: want an error, got nil")
	}
	// mr-0-0 may hold the old attempt or a complete new one, never a
	// truncated or missing file.
	if got := readOrEmpty(t, old); got != "old attempt\n" {
		if _, err := reduceHelper(old); err != nil || got == "" {
			t.Fatalf("mr-0-0 damaged by the failed attempt: %q", got)
		}
	}
	noTempFiles(t, dir)
}

// TestDoReduceFailureRemovesTempFile checks that a reduce attempt that
// fails after creating its temporary file (here: the final rename fails)
// removes that file.
func TestDoReduceFailureRemovesTempFile(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "input.txt")
	if err := os.WriteFile(input, []byte("a b"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := doMap(withContent(t, RequestTaskReply{Type: MapTask, TaskID: 0, FileName: input, NReduce: 1}), wordMap, dir, noProgress); err != nil {
		t.Fatal(err)
	}
	blockName(t, dir, "mr-out-0")
	if err := doReduce(RequestTaskReply{Type: ReduceTask, TaskID: 0, NMap: 1}, countReduce, dir, localFetch(dir), noProgress); err == nil {
		t.Fatal("doReduce with a blocked output name: want an error, got nil")
	}
	noTempFiles(t, dir)
}

// TestFetchIntermediateOverRPC starts a real file server on 127.0.0.1:0 in a
// temporary directory and fetches from it over TCP: a present file comes
// back byte for byte, a missing one is an error.
func TestFetchIntermediateOverRPC(t *testing.T) {
	dir := t.TempDir()
	want := `{"Key":"a","Value":"1"}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, intermediateName(3, 1)), []byte(want), 0o644); err != nil {
		t.Fatal(err)
	}
	l, err := startFileServer("127.0.0.1:0", dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	addr := l.Addr().String() // the real port, never :0

	got, err := fetchIntermediate(addr, 3, 1)
	if err != nil || string(got) != want {
		t.Fatalf("fetch mr-3-1: got %q, %v; want %q, nil", got, err, want)
	}
	if _, err := fetchIntermediate(addr, 3, 2); err == nil {
		t.Fatal("fetch of a missing mr-3-2: want an error, got nil")
	}
}

// closedAddr returns a 127.0.0.1 address where nobody listens: every dial
// is refused.
func closedAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return addr
}

// TestFetchWithRetryReportsFetchError: a refused connection (nobody listens
// at the address) fails at once, without retries, and the error is a
// *fetchError naming the map and address, which the worker loop turns into a
// ReportFetchFailure.
func TestFetchWithRetryReportsFetchError(t *testing.T) {
	addr := closedAddr(t)

	start := time.Now()
	_, err := fetchWithRetry([]string{"unused", addr}, 1, 0)
	var fe *fetchError
	if !errors.As(err, &fe) || fe.mapID != 1 || fe.addr != addr {
		t.Fatalf("got %v, want a *fetchError for map 1 at %s", err, addr)
	}
	if d := time.Since(start); d >= fetchRetryDelay {
		t.Errorf("a refused connection took %v: it was retried", d)
	}
}

// TestFetchRetriesOtherErrors: an error other than a refused connection
// (here: the holder answers, but the file is missing) is retried
// fetchAttempts times before giving up. Takes about 2 s.
func TestFetchRetriesOtherErrors(t *testing.T) {
	l, err := startFileServer("127.0.0.1:0", t.TempDir()) // serves an empty directory
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	start := time.Now()
	_, err = fetchWithRetry([]string{l.Addr().String()}, 0, 0)
	var fe *fetchError
	if !errors.As(err, &fe) {
		t.Fatalf("got %v, want a *fetchError", err)
	}
	if d, want := time.Since(start), time.Duration(fetchAttempts-1)*fetchRetryDelay; d < want {
		t.Errorf("gave up after %v, want at least %v (%d tries)", d, want, fetchAttempts)
	}
}

// TestFetchOrLocalFallsBack: when the fetch fails, the reducer uses its own
// copy of mr-x-y if it has one; without one, the fetch error stands.
func TestFetchOrLocalFallsBack(t *testing.T) {
	dir := t.TempDir()
	addrs := []string{closedAddr(t)}

	if _, err := fetchOrLocal(addrs, 0, 0, dir, false); err == nil {
		t.Fatal("no holder and no local copy: want an error, got nil")
	}

	want := `{"Key":"a","Value":"1"}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, intermediateName(0, 0)), []byte(want), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := fetchOrLocal(addrs, 0, 0, dir, false)
	if err != nil || string(got) != want {
		t.Fatalf("with a local copy: got %q, %v; want %q, nil", got, err, want)
	}
}

// TestCheckAdvertised: a loopback or unspecified advertised address is
// refused only when the coordinator is on another machine.
func TestCheckAdvertised(t *testing.T) {
	tcp := func(s string) net.Addr {
		a, err := net.ResolveTCPAddr("tcp", s)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	cases := []struct {
		network, coord, advertised string
		wantErr                    bool
	}{
		{"unix", "/var/tmp/5840-mr-0", "127.0.0.1:4000", false},
		{"tcp", "127.0.0.1:7777", "127.0.0.1:4000", false},
		{"tcp", "localhost:7777", "0.0.0.0:4000", false},
		{"tcp", ":7777", "127.0.0.1:4000", false},
		{"tcp", "10.0.0.5:7777", "10.0.0.6:4000", false},
		{"tcp", "10.0.0.5:7777", "127.0.0.1:4000", true},
		{"tcp", "10.0.0.5:7777", "0.0.0.0:4000", true},
		{"tcp", "10.0.0.5:7777", "[::]:4000", true},
		{"tcp", "coordinator.internal:7777", "127.0.0.1:4000", true},
	}
	for _, tc := range cases {
		err := checkAdvertised(tc.network, tc.coord, tcp(tc.advertised))
		if (err != nil) != tc.wantErr {
			t.Errorf("checkAdvertised(%s %s, %s) = %v, want error: %v", tc.network, tc.coord, tc.advertised, err, tc.wantErr)
		}
	}
}

// TestProgressReporterIsPeriodic: the reporter sends the latest progress
// every progressInterval while the task runs, and nothing after stop.
func TestProgressReporterIsPeriodic(t *testing.T) {
	defer func(old time.Duration) { progressInterval = old }(progressInterval)
	progressInterval = 10 * time.Millisecond

	var mu sync.Mutex // protects sent, written by the reporter's goroutine
	var sent []float64
	send := func(args ReportProgressArgs) {
		mu.Lock()
		sent = append(sent, args.Progress)
		mu.Unlock()
	}

	p := startProgressReporter(ReportProgressArgs{WorkerID: "w", Type: MapTask}, send)
	p.set(0.3)
	time.Sleep(100 * time.Millisecond) // about 10 intervals
	p.stop()

	mu.Lock()
	n, last := len(sent), 0.0
	if n > 0 {
		last = sent[n-1]
	}
	mu.Unlock()
	if n < 3 {
		t.Fatalf("%d reports in about 10 intervals, want several", n)
	}
	if last != 0.3 {
		t.Errorf("last report sent progress %v, want the latest value 0.3", last)
	}

	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(sent) != n {
		t.Errorf("%d reports sent after stop", len(sent)-n)
	}
}

// TestTaskProgressStages: doMap reports 0.5 when mapf returns and ends at 1;
// doReduce goes through its three thirds and ends at 1; both never go back.
func TestTaskProgressStages(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "input.txt")
	if err := os.WriteFile(input, []byte("a b c a"), 0o644); err != nil {
		t.Fatal(err)
	}
	check := func(name string, got []float64, first float64) {
		t.Helper()
		if len(got) == 0 || got[0] != first || got[len(got)-1] != 1 {
			t.Fatalf("%s progress %v: want it to start at %v and end at 1", name, got, first)
		}
		for i := 1; i < len(got); i++ {
			if got[i] < got[i-1] {
				t.Fatalf("%s progress went back: %v", name, got)
			}
		}
	}

	var mapProgress []float64
	reply := RequestTaskReply{Type: MapTask, TaskID: 0, FileName: input, NReduce: 1}
	if err := doMap(withContent(t, reply), wordMap, dir, func(v float64) { mapProgress = append(mapProgress, v) }); err != nil {
		t.Fatal(err)
	}
	check("map", mapProgress, 0.5)

	var reduceProgress []float64
	rreply := RequestTaskReply{Type: ReduceTask, TaskID: 0, NMap: 1}
	if err := doReduce(rreply, countReduce, dir, localFetch(dir), func(v float64) { reduceProgress = append(reduceProgress, v) }); err != nil {
		t.Fatal(err)
	}
	check("reduce", reduceProgress, 1.0/3)
}

// TestSlowdown: MR_SLOW is parsed as a duration; unset or invalid means no
// slowdown.
func TestSlowdown(t *testing.T) {
	for v, want := range map[string]time.Duration{"": 0, "20s": 20 * time.Second, "250ms": 250 * time.Millisecond, "soon": 0, "-1s": 0} {
		t.Setenv("MR_SLOW", v)
		if got := slowdown(); got != want {
			t.Errorf("MR_SLOW=%q: got %v, want %v", v, got, want)
		}
	}
}

// TestSlowAt: the wrapped setter passes every value on, and sleeps once, the
// first time the progress reaches the given stage.
func TestSlowAt(t *testing.T) {
	var got []float64
	set := slowAt(func(v float64) { got = append(got, v) }, 0.5, 50*time.Millisecond)

	start := time.Now()
	set(0.2)
	if time.Since(start) >= 50*time.Millisecond {
		t.Fatal("slept before the stage was reached")
	}
	set(0.5)
	set(0.7)
	if d := time.Since(start); d < 50*time.Millisecond || d >= 100*time.Millisecond {
		t.Errorf("took %v, want one sleep of 50 ms", d)
	}
	if len(got) != 3 || got[0] != 0.2 || got[1] != 0.5 || got[2] != 0.7 {
		t.Errorf("values passed on: %v, want [0.2 0.5 0.7]", got)
	}
}

// fakeCoordinator serves Coordinator.RequestTask for the callRetry tests.
type fakeCoordinator struct {
	calls  int32 // number of RequestTask calls; atomic
	refuse bool  // return an error from the handler
	answer bool  // fill the reply with a map task; otherwise leave it empty
}

func (f *fakeCoordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	atomic.AddInt32(&f.calls, 1)
	if f.refuse {
		return errors.New("refused by the handler")
	}
	if f.answer {
		reply.Type, reply.TaskID = MapTask, 4
	}
	return nil
}

// serveFake serves f over HTTP RPC on l, as the real coordinator does, until
// l is closed.
func serveFake(t *testing.T, l net.Listener, f *fakeCoordinator) {
	t.Helper()
	srv := rpc.NewServer()
	if err := srv.RegisterName("Coordinator", f); err != nil {
		t.Fatal(err)
	}
	go http.Serve(l, srv) // rpc.Server answers the CONNECT that DialHTTP sends
}

// useCoordinatorAt points the worker's calls at addr (TCP) for this test.
func useCoordinatorAt(t *testing.T, addr string) {
	t.Setenv("MR_COORDINATOR", addr)
}

// TestCallRetryWaitsForCoordinator: a coordinator that appears a few hundred
// milliseconds after the first try (as after a restart) is reached.
func TestCallRetryWaitsForCoordinator(t *testing.T) {
	addr := closedAddr(t)
	useCoordinatorAt(t, addr)
	f := &fakeCoordinator{answer: true}
	go func() {
		time.Sleep(300 * time.Millisecond)
		l, err := net.Listen("tcp", addr)
		if err != nil {
			t.Errorf("listen on %s: %v", addr, err)
			return
		}
		t.Cleanup(func() { l.Close() })
		serveFake(t, l, f)
	}()

	start := time.Now()
	reply := RequestTaskReply{}
	if err := callRetry("Coordinator.RequestTask", &RequestTaskArgs{}, &reply); err != nil {
		t.Fatalf("callRetry: %v", err)
	}
	if d := time.Since(start); d < 300*time.Millisecond {
		t.Errorf("returned after %v, before the coordinator existed", d)
	}
	if reply.Type != MapTask || reply.TaskID != 4 {
		t.Errorf("reply %+v, want the fake's map task 4", reply)
	}
}

// TestCallRetryGivesUp: a coordinator that never comes back makes callRetry
// return errUnreachable after coordinatorWait.
func TestCallRetryGivesUp(t *testing.T) {
	defer func(old time.Duration) { coordinatorWait = old }(coordinatorWait)
	coordinatorWait = 300 * time.Millisecond
	useCoordinatorAt(t, closedAddr(t))

	start := time.Now()
	err := callRetry("Coordinator.RequestTask", &RequestTaskArgs{}, &RequestTaskReply{})
	if !errors.Is(err, errUnreachable) {
		t.Fatalf("got %v, want errUnreachable", err)
	}
	if d := time.Since(start); d < coordinatorWait || d > coordinatorWait+2*retryInterval {
		t.Errorf("gave up after %v, want about %v", d, coordinatorWait)
	}
}

// TestCallRetryHandlerError: an error returned by the handler is returned at
// once, without retrying: the coordinator is there and answered.
func TestCallRetryHandlerError(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	f := &fakeCoordinator{refuse: true}
	serveFake(t, l, f)
	useCoordinatorAt(t, l.Addr().String())

	err = callRetry("Coordinator.RequestTask", &RequestTaskArgs{}, &RequestTaskReply{})
	var serverErr rpc.ServerError
	if !errors.As(err, &serverErr) || errors.Is(err, errUnreachable) {
		t.Fatalf("got %v, want the handler's error", err)
	}
	if n := atomic.LoadInt32(&f.calls); n != 1 {
		t.Errorf("the handler was called %d times, want 1 (no retry)", n)
	}
}

// TestCallRetryZeroesReply: the reply is zeroed before the call, so fields
// the handler leaves unset do not keep stale values (net/rpc does not clear
// them).
func TestCallRetryZeroesReply(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	serveFake(t, l, &fakeCoordinator{}) // answers with an empty reply: WaitTask
	useCoordinatorAt(t, l.Addr().String())

	reply := RequestTaskReply{Type: ReduceTask, TaskID: 7, MapAddrs: []string{"stale:1"}}
	if err := callRetry("Coordinator.RequestTask", &RequestTaskArgs{}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Type != WaitTask || reply.TaskID != 0 || reply.MapAddrs != nil {
		t.Errorf("reply %+v, want the zero reply (WaitTask)", reply)
	}
}

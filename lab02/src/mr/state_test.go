package mr

//
// Unit tests for the coordinator's state file (2.2). Every test that
// persists works in its own temporary directory.
//

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// persisting returns a coordinator for files and nReduce that saves its
// state in a temporary directory, as MakeCoordinator's does in ".".
func persisting(t *testing.T, files []string, nReduce int) *Coordinator {
	t.Helper()
	c := newCoordinator(files, nReduce)
	c.outDir = t.TempDir()
	c.statePath = filepath.Join(c.outDir, stateFileName)
	return c
}

// restarted returns a new coordinator for the same job as c, which loads c's
// state file at time now, as a coordinator restarted with the same command.
func restarted(t *testing.T, c *Coordinator, now time.Time) *Coordinator {
	t.Helper()
	files := make([]string, len(c.mapTasks))
	for i := range c.mapTasks {
		files[i] = c.mapTasks[i].filename
	}
	r := newCoordinator(files, c.nReduce)
	r.outDir, r.statePath = c.outDir, c.statePath
	r.now = func() time.Time { return now }
	restoreState(r)
	return r
}

// readState decodes the state file of c, failing the test if it is missing.
func readState(t *testing.T, c *Coordinator) savedState {
	t.Helper()
	data, err := os.ReadFile(c.statePath)
	if err != nil {
		t.Fatalf("reading the state file: %v", err)
	}
	var s savedState
	if err := json.Unmarshal(data, &s); err != nil {
		t.Fatalf("decoding the state file: %v", err)
	}
	return s
}

// mixedJob returns a coordinator with 3 maps and 2 reduces in mixed states:
// map 0 done at h0:1; map 1 in progress on w5, attempt 3; map 2 in progress
// on w4, attempt 2; both reduces idle.
func mixedJob(t *testing.T) *Coordinator {
	t.Helper()
	c := persisting(t, []string{"a.txt", "b.txt", "c.txt"}, 2)
	requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w0", Addr: "h0:1"}) // map 0
	requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w1"})               // map 1
	requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w2"})               // map 2
	args := ReportTaskArgs{WorkerID: "w0", Addr: "h0:1", Type: MapTask, TaskID: 0, Attempt: 1}
	if err := c.ReportTask(&args, &ReportTaskReply{}); err != nil {
		t.Fatal(err)
	}
	requestAs(t, c, sec(11), RequestTaskArgs{WorkerID: "w3"}) // map 1, attempt 2
	requestAs(t, c, sec(11), RequestTaskArgs{WorkerID: "w4"}) // map 2, attempt 2
	requestAs(t, c, sec(22), RequestTaskArgs{WorkerID: "w5"}) // map 1, attempt 3
	return c
}

// TestStateRoundTrip: the saved state, loaded by a restarted coordinator,
// gives the same task states, attempt counters, runs and addresses; restored
// runs start (and were last heard) at the restart.
func TestStateRoundTrip(t *testing.T) {
	c := mixedJob(t)
	restart := sec(100)
	r := restarted(t, c, restart)

	for i := range c.mapTasks {
		a, b := c.mapTasks[i], r.mapTasks[i]
		if a.state != b.state || a.attempt != b.attempt || a.addr != b.addr {
			t.Errorf("map %d: restored state %v, attempt %d, addr %q; saved %v, %d, %q", i, b.state, b.attempt, b.addr, a.state, a.attempt, a.addr)
		}
		if a.state == inProgress {
			want := run{worker: a.current.worker, attempt: a.current.attempt, startTime: restart, lastReportTime: restart, restored: true}
			if b.current != want {
				t.Errorf("map %d: restored run %+v, want %+v", i, b.current, want)
			}
		}
	}
	if r.mapTasks[1].current.worker != "w5" || r.mapTasks[1].current.attempt != 3 || r.mapTasks[2].attempt != 2 {
		t.Errorf("restored map 1 %+v, map 2 attempt %d; want w5 attempt 3, and 2", r.mapTasks[1].current, r.mapTasks[2].attempt)
	}
	if r.mapsDone != 1 || r.reducesDone != 0 || r.reduceTasks[0].state != idle {
		t.Errorf("restored counters: %d maps, %d reduces done; want 1, 0", r.mapsDone, r.reducesDone)
	}
}

// TestPersistBeforeReply: when RequestTask or ReportTask returns, the file
// already shows the assignment or the completion; a progress report and a
// duplicate report do not rewrite it.
func TestPersistBeforeReply(t *testing.T) {
	c := persisting(t, []string{"a.txt"}, 1)
	if _, err := os.Stat(c.statePath); !os.IsNotExist(err) {
		t.Fatalf("a state file exists before any change: %v", err)
	}

	requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w1"})
	if m := readState(t, c).Maps[0]; m.State != int(inProgress) || m.Attempt != 1 || m.Run == nil || m.Run.Worker != "w1" {
		t.Fatalf("after the assignment the file shows %+v, want in progress, attempt 1, worker w1", m)
	}

	before, _ := os.Stat(c.statePath)
	progressReport(t, c, sec(1), ReportProgressArgs{WorkerID: "w1", Type: MapTask, TaskID: 0, Attempt: 1, Progress: 0.5})
	if after, _ := os.Stat(c.statePath); !os.SameFile(before, after) {
		t.Error("a progress report rewrote the state file")
	}

	args := ReportTaskArgs{WorkerID: "w1", Addr: "h1:1", Type: MapTask, TaskID: 0, Attempt: 1}
	if err := c.ReportTask(&args, &ReportTaskReply{}); err != nil {
		t.Fatal(err)
	}
	if m := readState(t, c).Maps[0]; m.State != int(done) || m.Addr != "h1:1" {
		t.Fatalf("after the report the file shows %+v, want done at h1:1", m)
	}

	before, _ = os.Stat(c.statePath)
	if err := c.ReportTask(&args, &ReportTaskReply{}); err != nil { // a duplicate
		t.Fatal(err)
	}
	if after, _ := os.Stat(c.statePath); !os.SameFile(before, after) {
		t.Error("a duplicate report rewrote the state file")
	}
}

// TestStateMismatchStartsFresh: a state file of another job (nReduce, input
// names, version) or a corrupt one is ignored: the job starts fresh.
func TestStateMismatchStartsFresh(t *testing.T) {
	cases := map[string]func(s *savedState) []byte{
		"nReduce": func(s *savedState) []byte {
			s.NReduce, s.Reduces = 3, append(s.Reduces, savedTask{})
			return mustJSON(t, s)
		},
		"input names": func(s *savedState) []byte { s.Files[1] = "other.txt"; return mustJSON(t, s) },
		"version":     func(s *savedState) []byte { s.Version = 99; return mustJSON(t, s) },
		"corrupt":     func(s *savedState) []byte { return []byte(`{"Version": 1, "Maps": [`) },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			c := mixedJob(t)
			s := readState(t, c)
			if err := os.WriteFile(c.statePath, change(&s), 0o644); err != nil {
				t.Fatal(err)
			}
			r := restarted(t, c, sec(100))
			for i := range r.mapTasks {
				if r.mapTasks[i].state != idle || r.mapTasks[i].attempt != 0 {
					t.Fatalf("map %d restored from a mismatched file: %+v", i, r.mapTasks[i])
				}
			}
			if r.mapsDone != 0 {
				t.Fatalf("mapsDone = %d, want 0 (fresh start)", r.mapsDone)
			}
		})
	}
}

// mustJSON encodes s as the coordinator does.
func mustJSON(t *testing.T, s *savedState) []byte {
	t.Helper()
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// TestRestoredTasksContinue: after a restart, a task whose worker stays
// silent is reissued after the timeout with an attempt above the saved
// counter, while a task whose saved worker keeps reporting is kept.
func TestRestoredTasksContinue(t *testing.T) {
	restart := sec(100)
	r := restarted(t, mixedJob(t), restart) // map 1: w5, attempt 3; map 2: w4, attempt 2

	progressReport(t, r, restart.Add(8*time.Second), ReportProgressArgs{WorkerID: "w4", Type: MapTask, TaskID: 2, Attempt: 2, Progress: 0.5})
	got := requestAs(t, r, restart.Add(taskTimeout+time.Second), RequestTaskArgs{WorkerID: "w6"})
	if got.Type != MapTask || got.TaskID != 1 || got.Attempt != 4 {
		t.Fatalf("got %v %d attempt %d, want the silent map 1 reissued as attempt 4", got.Type, got.TaskID, got.Attempt)
	}
	if r.mapTasks[2].current.worker != "w4" || r.mapTasks[2].state != inProgress {
		t.Errorf("map 2, still reported by w4, was taken away: %+v", r.mapTasks[2])
	}
	if got := requestAs(t, r, restart.Add(taskTimeout+time.Second), RequestTaskArgs{WorkerID: "w7"}); got.Type != WaitTask {
		t.Errorf("got %v %d, want WaitTask (map 2 is kept by its worker)", got.Type, got.TaskID)
	}
}

// TestRestoredAddrIsResetByFetchFailure: a map's saved address is restored,
// so a fetch failure naming it after the restart resets that map.
func TestRestoredAddrIsResetByFetchFailure(t *testing.T) {
	c := persisting(t, []string{"a.txt", "b.txt"}, 1)
	for x, addr := range []string{"h0:1", "h1:1"} {
		requestAs(t, c, t0, RequestTaskArgs{WorkerID: "w" + addr, Addr: addr})
		args := ReportTaskArgs{WorkerID: "w" + addr, Addr: addr, Type: MapTask, TaskID: x, Attempt: 1}
		if err := c.ReportTask(&args, &ReportTaskReply{}); err != nil {
			t.Fatal(err)
		}
	}
	r := restarted(t, c, sec(100))
	red := requestAs(t, r, sec(100), RequestTaskArgs{WorkerID: "reducer"})
	if red.Type != ReduceTask || red.MapAddrs[0] != "h0:1" {
		t.Fatalf("got %v with MapAddrs %q, want reduce 0 with the restored addresses", red.Type, red.MapAddrs)
	}

	fetchFailure(t, r, 0, red.Attempt, 0, "h0:1")
	if m := r.mapTasks[0]; m.state != idle || r.mapsDone != 1 {
		t.Fatalf("map 0 after a fetch failure at its restored address: %+v, mapsDone %d; want idle, 1", m, r.mapsDone)
	}
	if s := readState(t, r); s.Maps[0].State != int(idle) || s.Reduces[0].State != int(idle) {
		t.Errorf("the reset was not saved: map 0 %+v, reduce 0 %+v", s.Maps[0], s.Reduces[0])
	}
}

// TestRestoredRunsNoDurations: a run restored after a restart does not feed
// the duration statistics (its start is the restart), and neither does a
// report whose attempt has no run (attempt 0); a run started after the
// restart does.
func TestRestoredRunsNoDurations(t *testing.T) {
	r := restarted(t, mixedJob(t), sec(100)) // map 1: w5, attempt 3 (restored)

	r.now = func() time.Time { return sec(130) }
	for _, args := range []ReportTaskArgs{
		{WorkerID: "w5", Type: MapTask, TaskID: 1, Attempt: 3}, // both restored runs finish
		{WorkerID: "w4", Type: MapTask, TaskID: 2, Attempt: 2},
	} {
		if err := r.ReportTask(&args, &ReportTaskReply{}); err != nil {
			t.Fatal(err)
		}
	}
	if r.mapDurations.count != 0 {
		t.Fatalf("a restored run was timed: %+v", r.mapDurations)
	}

	reduce0 := ReportTaskArgs{Type: ReduceTask, TaskID: 0, Attempt: 0, Output: []byte("x 1\n")} // never handed out
	if err := r.ReportTask(&reduce0, &ReportTaskReply{}); err != nil {
		t.Fatal(err)
	}
	if r.reduceDurations.count != 0 {
		t.Fatalf("an attempt-0 report was timed: %+v", r.reduceDurations)
	}

	got := requestAs(t, r, sec(130), RequestTaskArgs{WorkerID: "w8"}) // reduce 1, a fresh run
	r.now = func() time.Time { return sec(133) }
	args := ReportTaskArgs{WorkerID: "w8", Type: ReduceTask, TaskID: got.TaskID, Attempt: got.Attempt, Output: []byte("y 1\n")}
	if err := r.ReportTask(&args, &ReportTaskReply{}); err != nil {
		t.Fatal(err)
	}
	if d := r.reduceDurations; d.count != 1 || d.max != 3*time.Second {
		t.Errorf("reduce durations %+v, want one run of 3 s", d)
	}
}

// TestDoneRemovesStateAfterGrace: the state file stays during the exit grace
// (a crash then restarts into "all done") and is removed when Done()
// returns true; a later report does not write it again.
func TestDoneRemovesStateAfterGrace(t *testing.T) {
	c := persisting(t, []string{"a.txt"}, 1)
	request(t, c, t0)
	report(t, c, MapTask, 0, 1)
	request(t, c, t0)
	report(t, c, ReduceTask, 0, 1)

	c.now = func() time.Time { return t0 }
	if c.Done() {
		t.Fatal("Done() is true at once, before the grace")
	}
	if s := readState(t, c); s.Reduces[0].State != int(done) {
		t.Fatalf("during the grace the file shows reduce 0 %+v, want done", s.Reduces[0])
	}
	if r := restarted(t, c, t0); r.mapsDone != 1 || r.reducesDone != 1 {
		t.Errorf("a restart during the grace restored %d maps, %d reduces done; want all done", r.mapsDone, r.reducesDone)
	}

	c.now = func() time.Time { return t0.Add(exitGrace) }
	if !c.Done() {
		t.Fatal("Done() is false after the grace")
	}
	if _, err := os.Stat(c.statePath); !os.IsNotExist(err) {
		t.Fatalf("the state file is still there after Done() returned true: %v", err)
	}
	args := ReportTaskArgs{Type: MapTask, TaskID: 0, Attempt: 1} // late duplicate
	c.ReportTask(&args, &ReportTaskReply{})
	if _, err := os.Stat(c.statePath); !os.IsNotExist(err) {
		t.Error("the state file was written again after the job ended")
	}
}

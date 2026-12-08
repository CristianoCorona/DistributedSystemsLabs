package mr

//
// The coordinator's state on disk (2.2), so that a coordinator restarted with
// the same command continues the job instead of starting it over.
//
// The rule: no attempt number and no state change reaches a worker before it
// is on disk. Every handler that changes the saved state calls persist()
// before it replies; a crash between the two loses only the reply, and the
// worker retries it (2.2a).
//

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"
)

// stateFileName is the state file, in the coordinator's directory (c.outDir).
const stateFileName = "mr-coordinator-state.json"

// stateVersion is written in the file; a file with another version is ignored.
const stateVersion = 1

// savedState is the format of the state file. It has its own types, separate
// from the in-memory ones, so that the file format does not change by
// accident and only what a restart needs is saved. Not saved: the times,
// progress and backups of running attempts, the duration statistics, the
// workers table and the input contents (loadInputs reads them again); the
// done counters are recomputed from the states.
type savedState struct {
	Version int
	Files   []string // input file names, in map task order: must match to continue
	NReduce int      // must match to continue
	Maps    []savedTask
	Reduces []savedTask
}

// savedTask is one task in the state file.
type savedTask struct {
	State   int       // 0 idle, 1 in progress, 2 done: the order of taskState
	Attempt int       // the attempt counter: the next attempt gets Attempt+1
	Run     *savedRun `json:",omitempty"` // in progress: who runs the current attempt
	Addr    string    `json:",omitempty"` // done map: where its output can be fetched
}

// savedRun is the current attempt of a task in progress.
type savedRun struct {
	Worker  string
	Attempt int
}

// persist writes the coordinator's state to c.statePath, atomically and
// durably, before the caller replies to a worker. It is called with c.mu
// held: an exception to the rule of no disk I/O under the lock, accepted
// because the file is a few KB written a few dozen times per job, and the
// lock keeps the order of the writes equal to the order of the changes.
// On any error the coordinator stops: going on would let a reply get ahead
// of the disk, and a crashed coordinator is exactly what a restart recovers
// from. Persistence is off when c.statePath is empty (unit tests), and after
// the job is over (see Done).
func (c *Coordinator) persist() {
	if c.statePath == "" || c.finished {
		return
	}
	data, err := json.MarshalIndent(c.snapshot(), "", "  ")
	if err != nil {
		log.Fatalf("coordinator: encoding the state: %v", err)
	}
	if err := writeDurably(c.statePath, data); err != nil {
		log.Fatalf("coordinator: saving the state: %v", err)
	}
}

// snapshot returns the part of the state that a restart needs.
func (c *Coordinator) snapshot() savedState {
	s := savedState{Version: stateVersion, NReduce: c.nReduce}
	for i := range c.mapTasks {
		s.Files = append(s.Files, c.mapTasks[i].filename)
		s.Maps = append(s.Maps, saveTask(&c.mapTasks[i]))
	}
	for i := range c.reduceTasks {
		s.Reduces = append(s.Reduces, saveTask(&c.reduceTasks[i]))
	}
	return s
}

// saveTask returns the saved form of t.
func saveTask(t *task) savedTask {
	st := savedTask{State: int(t.state), Attempt: t.attempt}
	switch t.state {
	case inProgress:
		st.Run = &savedRun{Worker: t.current.worker, Attempt: t.current.attempt}
	case done:
		st.Addr = t.addr
	}
	return st
}

// writeDurably replaces path with data so that a crash at any moment leaves
// either the old file or the new one: a temporary file in the same
// directory, written and fsynced, then renamed over path, then an fsync of
// the directory so that the rename itself survives a crash.
func writeDurably(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// restoreState loads c.statePath, if it exists and belongs to this job (same
// version, input files and nReduce), into c, a coordinator that has not
// started serving. Done tasks stay done with their address; a task in
// progress gets back its worker and attempt, started and last heard now, so
// a dead worker's task is reissued after the timeout and a live worker keeps
// it through its progress reports; later attempts continue from the saved
// counter. A file that does not match or cannot be read is logged and
// ignored: the job starts fresh, and the first persist overwrites it.
func restoreState(c *Coordinator) {
	// Temporary files of a write interrupted by a crash are never valid.
	if leftovers, _ := filepath.Glob(c.statePath + ".tmp-*"); leftovers != nil {
		for _, f := range leftovers {
			os.Remove(f)
		}
	}
	data, err := os.ReadFile(c.statePath)
	if os.IsNotExist(err) {
		return // a new job
	}
	if err != nil {
		log.Printf("coordinator: cannot read %s (%v): starting the job fresh", c.statePath, err)
		return
	}
	var s savedState
	if err := json.Unmarshal(data, &s); err != nil {
		log.Printf("coordinator: cannot parse %s (%v): starting the job fresh", c.statePath, err)
		return
	}
	if why := c.mismatch(&s); why != "" {
		log.Printf("coordinator: %s is not this job's (%s): starting the job fresh", c.statePath, why)
		return
	}

	now := c.now()
	c.mapsDone, c.reducesDone = 0, 0
	for i, st := range s.Maps {
		if restoreTask(&c.mapTasks[i], st, now) {
			c.mapsDone++
		}
	}
	for i, st := range s.Reduces {
		if restoreTask(&c.reduceTasks[i], st, now) {
			c.reducesDone++
		}
	}
	log.Printf("coordinator: continuing the job from %s: %d/%d maps, %d/%d reduces done",
		c.statePath, c.mapsDone, len(c.mapTasks), c.reducesDone, len(c.reduceTasks))
}

// mismatch returns why s cannot be this coordinator's job, or "" if it can.
func (c *Coordinator) mismatch(s *savedState) string {
	switch {
	case s.Version != stateVersion:
		return fmt.Sprintf("version %d, want %d", s.Version, stateVersion)
	case s.NReduce != c.nReduce || len(s.Reduces) != c.nReduce:
		return fmt.Sprintf("nReduce %d, want %d", s.NReduce, c.nReduce)
	case len(s.Files) != len(c.mapTasks) || len(s.Maps) != len(c.mapTasks):
		return fmt.Sprintf("%d input files, want %d", len(s.Files), len(c.mapTasks))
	}
	for i, f := range s.Files {
		if f != c.mapTasks[i].filename {
			return fmt.Sprintf("input %d is %s, want %s", i, f, c.mapTasks[i].filename)
		}
	}
	for _, tasks := range [][]savedTask{s.Maps, s.Reduces} {
		for i, st := range tasks {
			if st.State < int(idle) || st.State > int(done) || (st.State == int(inProgress) && st.Run == nil) {
				return fmt.Sprintf("task %d has an invalid state", i)
			}
		}
	}
	return ""
}

// restoreTask sets t from its saved form and reports whether it is done.
func restoreTask(t *task, st savedTask, now time.Time) bool {
	t.state = taskState(st.State)
	t.attempt = st.Attempt
	switch t.state {
	case inProgress:
		// restored: its start is the restart, so it must not count as a
		// duration for the speculation rule.
		t.current = run{worker: st.Run.Worker, attempt: st.Run.Attempt, startTime: now, lastReportTime: now, restored: true}
	case done:
		t.addr = st.Addr
	}
	return t.state == done
}

// removeState deletes the state file once the job is over. Otherwise a later
// job in the same directory, with the same inputs, would load a finished
// state and end at once without running anything.
func (c *Coordinator) removeState() {
	if c.statePath == "" {
		return
	}
	if err := os.Remove(c.statePath); err != nil && !os.IsNotExist(err) {
		log.Printf("coordinator: removing %s: %v", c.statePath, err)
	}
}

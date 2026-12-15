package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//

import (
	"bytes"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"6.5840/labgob"
	"6.5840/labrpc"
)

// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in part 2D you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh, but set CommandValid to false for these
// other uses.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int

	// For 2D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

type LogEntry struct {
	Term    int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()
	applyCh   chan ApplyMsg       // channel to send ApplyMsg to service (or tester)

	currentTerm int
	votedFor    int
	role        int
	log         []LogEntry
	commitIndex int // index of highest log entry known to be committed
	lastApplied int // index of highest log entry applied to state machine by this peer

	electionDeadline time.Time
	nextHeartbeat    time.Time
	nextIndex        []int // for each peer, index of the next log entry to send to that peer (for leaders)
	matchIndex       []int // for each peer, index of highest log entry known to be replicated on that peer (for leaders)

	lastIncludedIndex int
	lastIncludedTerm  int
	snapshot          []byte
}

const (
	follower = iota
	candidate
	leader
)

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == leader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	_ = e.Encode(rf.currentTerm)
	_ = e.Encode(rf.votedFor)
	_ = e.Encode(rf.lastIncludedIndex)
	_ = e.Encode(rf.lastIncludedTerm)
	_ = e.Encode(rf.log)
	rf.persister.Save(w.Bytes(), rf.snapshot)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		rf.log = []LogEntry{{Term: 0}}
		rf.votedFor = -1
		rf.lastIncludedIndex = 0
		rf.lastIncludedTerm = 0
		rf.commitIndex = 0
		rf.lastApplied = 0
		rf.snapshot = rf.persister.ReadSnapshot()
		return
	}

	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var term, voted, snapshotIndex, snapshotTerm int
	var raftLog []LogEntry
	if d.Decode(&term) != nil ||
		d.Decode(&voted) != nil ||
		d.Decode(&snapshotIndex) != nil ||
		d.Decode(&snapshotTerm) != nil ||
		d.Decode(&raftLog) != nil {
		log.Fatalf("failed to decode persisted state: %v", data)
	}
	rf.currentTerm = term
	rf.votedFor = voted
	rf.lastIncludedIndex = snapshotIndex
	rf.lastIncludedTerm = snapshotTerm
	rf.snapshot = rf.persister.ReadSnapshot()
	if len(raftLog) == 0 {
		raftLog = []LogEntry{{Term: 0}}
	}
	rf.log = raftLog
	rf.commitIndex = snapshotIndex
	rf.lastApplied = snapshotIndex
	rf.role = follower
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.lastIncludedIndex || index > rf.lastLogIndex() {
		return
	}
	term := rf.termAt(index)
	if index > rf.commitIndex {
		return
	}

	cut := index - rf.lastIncludedIndex
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = term
	rf.snapshot = append([]byte(nil), snapshot...)
	rf.log = append([]LogEntry{{Term: 0}}, rf.log[cut+1:]...)
	rf.persist()
}

type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.VoteGranted = false
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerNewTerm(args.Term)
	}

	myTerm := rf.lastLogTerm()
	myIndex := rf.lastLogIndex()
	isUpToDate := args.LastLogTerm > myTerm ||
		(args.LastLogTerm == myTerm && args.LastLogIndex >= myIndex)
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && isUpToDate {
		rf.votedFor = args.CandidateId
		rf.role = follower
		rf.resetElectionDeadline()
		rf.persist()
		reply.VoteGranted = true
	}
	reply.Term = rf.currentTerm
}

func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	return rf.peers[server].Call("Raft.RequestVote", args, reply)
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictIndex int
	ConflictTerm  int
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.Success = false
	reply.ConflictIndex = 0
	reply.ConflictTerm = 0
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerNewTerm(args.Term)
		reply.Term = rf.currentTerm
	}
	rf.role = follower
	rf.resetElectionDeadline()

	// If the PrevLogIndex required to append the entries has been compacted away,
	// we cannot append the entries. We notify the leader that we want entries
	// starting from the last included index + 1, i.e. right after the snapshot.
	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.ConflictIndex = rf.lastIncludedIndex + 1
		return
	}
	// If the PrevLogIndex is greater than our last log index, we cannot append the
	// entries, since we are missing entries. We notify the leader that we want
	// entries starting from our last log index + 1.
	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.ConflictIndex = rf.lastLogIndex() + 1
		return
	}
	// If the term at PrevLogIndex does not match the PrevLogTerm, we cannot append the
	// entries, because the entry stored at that index is not consitent with the leader.
	// We notify the leader of the conflicting term and the first index of that term,
	// so that the leader can determine which entries to send to fix the inconsistency.
	if rf.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		reply.ConflictTerm = rf.termAt(args.PrevLogIndex)
		reply.ConflictIndex = rf.firstIndexForConflictingTerm(reply.ConflictTerm)
		return
	}

	for i, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + i
		if index <= rf.lastLogIndex() {
			if rf.termAt(index) != entry.Term {
				rf.log = rf.log[:index-rf.lastIncludedIndex]
				rf.log = append(rf.log, args.Entries[i:]...)
				rf.persist()
				break
			}
		} else {
			rf.log = append(rf.log, args.Entries[i:]...)
			rf.persist()
			break
		}
	}

	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, args.PrevLogIndex+len(args.Entries))
	}
	rf.persist() // TODO: is this unnecessary? if so remove
	reply.Success = true
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	return rf.peers[server].Call("Raft.AppendEntries", args, reply)
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		rf.mu.Unlock()
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerNewTerm(args.Term)
	}
	rf.role = follower
	rf.resetElectionDeadline()
	reply.Term = rf.currentTerm

	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		rf.mu.Unlock()
		return
	}

	shouldApplySnapshot := args.LastIncludedIndex > rf.lastApplied
	suffix := []LogEntry{}
	if args.LastIncludedIndex < rf.lastLogIndex() &&
		args.LastIncludedTerm == rf.termAt(args.LastIncludedIndex) {
		suffixStart := args.LastIncludedIndex - rf.lastIncludedIndex + 1
		if suffixStart < len(rf.log) {
			suffix = append(suffix, rf.log[suffixStart:]...)
		}
	}
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.snapshot = append([]byte(nil), args.Data...)
	rf.log = append([]LogEntry{{Term: 0}}, suffix...)
	if rf.commitIndex < args.LastIncludedIndex {
		rf.commitIndex = args.LastIncludedIndex
	}
	if rf.lastApplied < args.LastIncludedIndex {
		rf.lastApplied = args.LastIncludedIndex
	}
	rf.persist()
	rf.mu.Unlock()

	if shouldApplySnapshot {
		rf.applyCh <- ApplyMsg{
			SnapshotValid: true,
			Snapshot:      append([]byte(nil), args.Data...),
			SnapshotTerm:  args.LastIncludedTerm,
			SnapshotIndex: args.LastIncludedIndex,
		}
	}
}

func (rf *Raft) sendInstallSnapshot(server int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	return rf.peers[server].Call("Raft.InstallSnapshot", args, reply)
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.role != leader {
		return -1, rf.currentTerm, false
	}
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	index := rf.lastLogIndex()
	rf.persist()
	go rf.sendAppendEntriesToAll()
	return index, rf.currentTerm, true
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

func (rf *Raft) lastLogIndex() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) lastLogTerm() int {
	if rf.lastLogIndex() == rf.lastIncludedIndex {
		return rf.lastIncludedTerm
	}
	return rf.log[len(rf.log)-1].Term
}

func (rf *Raft) termAt(index int) int {
	if index < rf.lastIncludedIndex {
		return -1
	}
	if index == rf.lastIncludedIndex {
		return rf.lastIncludedTerm
	}
	pos := index - rf.lastIncludedIndex
	if pos >= len(rf.log) {
		return -1
	}
	return rf.log[pos].Term
}

func (rf *Raft) firstIndexForConflictingTerm(term int) int {
	if term == rf.lastIncludedTerm {
		return rf.lastIncludedIndex
	}
	for i := rf.lastIncludedIndex + 1; i <= rf.lastLogIndex(); i++ {
		if rf.termAt(i) == term {
			return i
		}
	}
	return rf.lastIncludedIndex + 1
}

func (rf *Raft) resetElectionDeadline() {
	ms := 300 + rand.Intn(151) // TODO: Make this two constants that can be changed in one place
	rf.electionDeadline = time.Now().Add(time.Duration(ms) * time.Millisecond)
}

func (rf *Raft) beginElection() {
	rf.mu.Lock()
	rf.role = candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	term := rf.currentTerm
	lastIndex := rf.lastLogIndex()
	lastTerm := rf.lastLogTerm()
	rf.resetElectionDeadline()
	rf.persist()
	rf.mu.Unlock()

	votes := 1
	var voteMu sync.Mutex
	var peersDone sync.WaitGroup
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		peersDone.Add(1)
		go func(peer int) {
			defer peersDone.Done()
			args := &RequestVoteArgs{
				Term: term, CandidateId: rf.me,
				LastLogIndex: lastIndex, LastLogTerm: lastTerm,
			}
			reply := &RequestVoteReply{}
			if !rf.sendRequestVote(peer, args, reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.votedFor = -1
				rf.role = follower
				rf.persist()
				rf.resetElectionDeadline()
				return
			}
			if rf.role != candidate || rf.currentTerm != term {
				return
			}
			if reply.VoteGranted {
				voteMu.Lock()
				votes++
				got := votes
				voteMu.Unlock()
				if got > len(rf.peers)/2 {
					rf.role = leader
					for i := range rf.peers {
						rf.nextIndex[i] = rf.lastLogIndex() + 1
						rf.matchIndex[i] = 0
					}
					rf.matchIndex[rf.me] = rf.lastLogIndex()
					rf.nextHeartbeat = time.Now()
					rf.resetElectionDeadline()
					go rf.sendAppendEntriesToAll()
				}
			}
		}(peer)
	}
}

func (rf *Raft) sendAppendEntriesToAll() {
	for peer := range rf.peers {
		if peer != rf.me {
			go rf.sendAppendEntriesTo(peer)
		}
	}
}

func (rf *Raft) sendAppendEntriesTo(peer int) {
	rf.mu.Lock()
	if rf.role != leader {
		rf.mu.Unlock()
		return
	}
	term := rf.currentTerm
	next := rf.nextIndex[peer]
	if next <= rf.lastIncludedIndex {
		args := &InstallSnapshotArgs{
			Term: term, LeaderId: rf.me,
			LastIncludedIndex: rf.lastIncludedIndex,
			LastIncludedTerm:  rf.lastIncludedTerm,
			Data:              append([]byte(nil), rf.snapshot...),
		}
		rf.mu.Unlock()
		reply := &InstallSnapshotReply{}
		if rf.sendInstallSnapshot(peer, args, reply) {
			rf.mu.Lock()
			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.votedFor = -1
				rf.role = follower
				rf.persist()
				rf.resetElectionDeadline()
			} else if rf.role == leader && rf.currentTerm == term {
				if args.LastIncludedIndex > rf.matchIndex[peer] {
					rf.matchIndex[peer] = args.LastIncludedIndex
				}
				rf.nextIndex[peer] = rf.matchIndex[peer] + 1
				rf.advanceCommitIndex()
			}
			rf.mu.Unlock()
		}
		return
	}
	if next > rf.lastLogIndex()+1 {
		next = rf.lastLogIndex() + 1
		rf.nextIndex[peer] = next
	}
	prev := next - 1
	prevTerm := rf.termAt(prev)
	entries := append([]LogEntry(nil), rf.log[next-rf.lastIncludedIndex:]...)
	args := &AppendEntriesArgs{
		Term: term, LeaderId: rf.me, PrevLogIndex: prev,
		PrevLogTerm: prevTerm, Entries: entries,
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	reply := &AppendEntriesReply{}
	if !rf.sendAppendEntries(peer, args, reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.votedFor = -1
		rf.role = follower
		rf.persist()
		rf.resetElectionDeadline()
		return
	}
	if rf.role != leader || rf.currentTerm != term {
		return
	}
	if reply.Success {
		match := args.PrevLogIndex + len(args.Entries)
		if match > rf.matchIndex[peer] {
			rf.matchIndex[peer] = match
		}
		rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		rf.advanceCommitIndex()
	} else if reply.ConflictTerm != 0 {
		newNext := reply.ConflictIndex
		for i := rf.lastLogIndex(); i >= rf.lastIncludedIndex+1; i-- {
			if rf.termAt(i) == reply.ConflictTerm {
				newNext = i + 1
				break
			}
		}
		if newNext < 1 {
			newNext = 1
		}
		rf.nextIndex[peer] = newNext
		go rf.sendAppendEntriesTo(peer) // TODO: should we resend immediately or wait for the next heartbeat? The paper doesn't specify, but it seems like we should wait for the next heartbeat.
	} else if reply.ConflictIndex > 0 {
		rf.nextIndex[peer] = reply.ConflictIndex
		go rf.sendAppendEntriesTo(peer) // TODO: should we resend immediately or wait for the next heartbeat? The paper doesn't specify, but it seems like we should wait for the next heartbeat.
	}
}

func (rf *Raft) advanceCommitIndex() {
	for index := rf.lastLogIndex(); index > rf.commitIndex; index-- {
		if rf.termAt(index) != rf.currentTerm {
			continue
		}
		replicas := 1
		for peer := 0; peer < len(rf.peers); peer++ {
			if peer != rf.me && rf.matchIndex[peer] >= index {
				replicas++
			}
		}
		if replicas > len(rf.peers)/2 {
			rf.commitIndex = index
			rf.persist()
			break
		}
	}
}

// Caller must hold rf.mu.
func (rf *Raft) becomeFollowerNewTerm(term int) {
	rf.role = follower
	rf.currentTerm = term
	rf.votedFor = -1
	rf.persist()
}

func (rf *Raft) applier() {
	for !rf.killed() {
		rf.mu.Lock()
		if rf.commitIndex > rf.lastApplied {
			index := rf.lastApplied + 1
			if index <= rf.lastIncludedIndex {
				rf.lastApplied = rf.lastIncludedIndex
				rf.mu.Unlock()
				time.Sleep(10 * time.Millisecond)
				continue
			}
			entry := rf.log[index-rf.lastIncludedIndex]
			rf.lastApplied = index
			rf.mu.Unlock()
			rf.applyCh <- ApplyMsg{
				CommandValid: true,
				Command:      entry.Command,
				CommandIndex: index,
			}
		} else {
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func (rf *Raft) ticker() {
	for !rf.killed() {
		rf.mu.Lock()
		now := time.Now()
		if rf.role == leader {
			if !now.Before(rf.nextHeartbeat) {
				rf.nextHeartbeat = now.Add(100 * time.Millisecond) // TODO: Make this a constant that can be changed in one place
				rf.mu.Unlock()
				rf.sendAppendEntriesToAll()
			} else {
				rf.mu.Unlock()
			}
		} else if !now.Before(rf.electionDeadline) {
			rf.mu.Unlock()
			rf.beginElection()
		} else {
			rf.mu.Unlock()
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.applyCh = applyCh
	rf.role = follower
	rf.votedFor = -1
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	rf.resetElectionDeadline()
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()
	// start applier goroutine to apply committed log entries
	go rf.applier()
	return rf
}

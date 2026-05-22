// Raft consensus algorithm implementation.
// See https://raft.github.io/raft.pdf for the paper.

package raft

import (
	"bytes"
	"encoding/gob"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"raft-mapreduce-kvstore/src/labrpc"
)

// Debugging — set to true to enable verbose logging.
const Debug = false

func DPrintf(format string, a ...interface{}) {
	if Debug {
		log.Printf(format, a...)
	}
}

// raft node states
type raftState int

const (
	follower  raftState = iota
	candidate raftState = iota
	leader    raftState = iota
)

const (
	heartbeatInterval  = 100 * time.Millisecond
	electionTimeoutMin = 300 * time.Millisecond
	electionTimeoutMax = 600 * time.Millisecond
)

// ApplyMsg is sent on the applyCh channel when a log entry is committed,
// or when the state machine should install a snapshot.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
	CommandTerm  int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

// LogEntry holds a replicated command and the term it was received in.
type LogEntry struct {
	Command interface{}
	Term    int
}

// Raft is a single Raft peer.
type Raft struct {
	mu        sync.Mutex
	peers     []*labrpc.ClientEnd
	persister *Persister
	me        int
	dead      int32

	// Persistent state (must persist before responding to RPCs)
	currentTerm int
	votedFor    int // -1 if none
	log         []LogEntry

	// Snapshot persistent state
	lastIncludedIndex int
	lastIncludedTerm  int

	// Volatile state
	commitIndex int
	lastApplied int
	state       raftState

	// Leader volatile state (reinitialized on election)
	nextIndex  []int
	matchIndex []int

	// Timing
	lastHeartbeat time.Time

	// Apply channel and condition
	applyCh         chan ApplyMsg
	applyCond       *sync.Cond
	pendingSnapshot *ApplyMsg

	// Per-peer replication signal channels (buffered size 1)
	replicateCh []chan struct{}
}

// ----- Log helpers -----
// log[i] has global index lastIncludedIndex + i.
// log[0] is a dummy entry for the snapshot boundary.

func (rf *Raft) lastLogIndex() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) logAt(globalIdx int) LogEntry {
	return rf.log[globalIdx-rf.lastIncludedIndex]
}

func (rf *Raft) termAt(globalIdx int) int {
	if globalIdx < rf.lastIncludedIndex {
		log.Panicf("raft %d: termAt %d < lastIncludedIndex %d", rf.me, globalIdx, rf.lastIncludedIndex)
	}
	return rf.log[globalIdx-rf.lastIncludedIndex].Term
}

func randomElectionTimeout() time.Duration {
	delta := int64(electionTimeoutMax - electionTimeoutMin)
	return electionTimeoutMin + time.Duration(rand.Int63n(delta))
}

// signalReplicate wakes up all per-peer replication goroutines (non-blocking).
// Safe to call with or without rf.mu held.
func (rf *Raft) signalReplicate() {
	for i := range rf.peers {
		if i != rf.me {
			select {
			case rf.replicateCh[i] <- struct{}{}:
			default:
			}
		}
	}
}

// ----- Persistence -----

func (rf *Raft) encodeState() []byte {
	w := new(bytes.Buffer)
	e := gob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	e.Encode(rf.lastIncludedIndex)
	e.Encode(rf.lastIncludedTerm)
	return w.Bytes()
}

func (rf *Raft) persist() {
	rf.persister.SaveRaftState(rf.encodeState())
}

func (rf *Raft) persistWithSnapshot(snapshot []byte) {
	rf.persister.SaveStateAndSnapshot(rf.encodeState(), snapshot)
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	r := bytes.NewBuffer(data)
	d := gob.NewDecoder(r)
	var currentTerm, votedFor, lastIncludedIndex, lastIncludedTerm int
	var lg []LogEntry
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&lg) != nil ||
		d.Decode(&lastIncludedIndex) != nil ||
		d.Decode(&lastIncludedTerm) != nil {
		log.Panicf("raft %d: failed to decode persisted state", rf.me)
	}
	rf.currentTerm = currentTerm
	rf.votedFor = votedFor
	rf.log = lg
	rf.lastIncludedIndex = lastIncludedIndex
	rf.lastIncludedTerm = lastIncludedTerm
}

// ----- RPC types -----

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
	ConflictTerm  int // -1 if follower log too short
	ConflictIndex int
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

// ----- RequestVote RPC -----

func (rf *Raft) isLogUpToDate(candidateLastIdx, candidateLastTerm int) bool {
	myLastIdx := rf.lastLogIndex()
	myLastTerm := rf.termAt(myLastIdx)
	if candidateLastTerm != myLastTerm {
		return candidateLastTerm > myLastTerm
	}
	return candidateLastIdx >= myLastIdx
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = follower
		rf.persist()
	}
	reply.Term = rf.currentTerm

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) &&
		rf.isLogUpToDate(args.LastLogIndex, args.LastLogTerm) {
		rf.votedFor = args.CandidateId
		rf.lastHeartbeat = time.Now()
		rf.persist()
		reply.VoteGranted = true
	}
}

func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	return rf.peers[server].Call("Raft.RequestVote", args, reply)
}

// ----- AppendEntries RPC -----

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.Success = false
	reply.ConflictTerm = -1
	reply.ConflictIndex = 0

	if args.Term < rf.currentTerm {
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.persist()
	}
	rf.state = follower
	rf.lastHeartbeat = time.Now()

	reply.Term = rf.currentTerm

	// PrevLogIndex is in a snapshot we already applied — fast-forward.
	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.ConflictIndex = rf.lastIncludedIndex + 1
		return
	}

	// Our log is shorter than leader expects.
	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.ConflictIndex = rf.lastLogIndex() + 1
		return
	}

	// Term mismatch at PrevLogIndex.
	if rf.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		ct := rf.termAt(args.PrevLogIndex)
		reply.ConflictTerm = ct
		idx := args.PrevLogIndex
		for idx > rf.lastIncludedIndex && rf.termAt(idx-1) == ct {
			idx--
		}
		reply.ConflictIndex = idx
		return
	}

	// Merge entries, truncating conflicts.
	for i, entry := range args.Entries {
		globalIdx := args.PrevLogIndex + 1 + i
		if globalIdx <= rf.lastLogIndex() {
			if rf.termAt(globalIdx) != entry.Term {
				rf.log = rf.log[:globalIdx-rf.lastIncludedIndex]
				rf.log = append(rf.log, args.Entries[i:]...)
				break
			}
		} else {
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}
	}
	rf.persist()

	if args.LeaderCommit > rf.commitIndex {
		newCommit := args.LeaderCommit
		if rf.lastLogIndex() < newCommit {
			newCommit = rf.lastLogIndex()
		}
		rf.commitIndex = newCommit
		rf.applyCond.Signal()
	}

	reply.Success = true
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	return rf.peers[server].Call("Raft.AppendEntries", args, reply)
}

// ----- InstallSnapshot RPC -----

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm

	if args.Term < rf.currentTerm {
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}
	rf.state = follower
	rf.lastHeartbeat = time.Now()

	reply.Term = rf.currentTerm

	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		rf.persist()
		return
	}

	// Retain any log entries after the snapshot boundary.
	if args.LastIncludedIndex < rf.lastLogIndex() &&
		rf.termAt(args.LastIncludedIndex) == args.LastIncludedTerm {
		rf.log = append([]LogEntry{{Term: args.LastIncludedTerm}},
			rf.log[args.LastIncludedIndex-rf.lastIncludedIndex+1:]...)
	} else {
		rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	}

	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.persistWithSnapshot(args.Data)

	if rf.commitIndex < args.LastIncludedIndex {
		rf.commitIndex = args.LastIncludedIndex
	}
	if rf.lastApplied < args.LastIncludedIndex {
		rf.lastApplied = args.LastIncludedIndex
		rf.pendingSnapshot = &ApplyMsg{
			SnapshotValid: true,
			Snapshot:      args.Data,
			SnapshotTerm:  args.LastIncludedTerm,
			SnapshotIndex: args.LastIncludedIndex,
		}
		rf.applyCond.Signal()
	}
}

func (rf *Raft) sendInstallSnapshot(server int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	return rf.peers[server].Call("Raft.InstallSnapshot", args, reply)
}

// ----- Election -----

func (rf *Raft) startElection() {
	rf.state = candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.lastHeartbeat = time.Now()
	rf.persist()

	term := rf.currentTerm
	lastIdx := rf.lastLogIndex()
	lastTerm := rf.termAt(lastIdx)

	votes := int32(1)
	needed := int32(len(rf.peers)/2 + 1)

	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(server int) {
			args := RequestVoteArgs{
				Term:         term,
				CandidateId:  rf.me,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			}
			reply := RequestVoteReply{}
			if !rf.sendRequestVote(server, &args, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.votedFor = -1
				rf.state = follower
				rf.persist()
				return
			}
			if rf.state != candidate || rf.currentTerm != term {
				return
			}
			if !reply.VoteGranted {
				return
			}
			if atomic.AddInt32(&votes, 1) == needed {
				rf.becomeLeader()
			}
		}(i)
	}
}

func (rf *Raft) becomeLeader() {
	rf.state = leader
	for i := range rf.nextIndex {
		rf.nextIndex[i] = rf.lastLogIndex() + 1
		rf.matchIndex[i] = 0
	}
	rf.matchIndex[rf.me] = rf.lastLogIndex()
	DPrintf("[%d] became leader, term=%d", rf.me, rf.currentTerm)
	// Signal persistent replication goroutines to send initial heartbeats.
	rf.signalReplicate()
}

// ----- Per-peer replication goroutines -----

// replicationGoroutine is a persistent goroutine (one per peer) that handles
// all replication to that peer. It receives signals and immediately spawns a
// replicateTo goroutine for each signal, then goes back to waiting. This
// ensures heartbeat signals are processed even while a previous RPC is in
// flight, which is critical for timely LeaderCommit propagation.
func (rf *Raft) replicationGoroutine(server int) {
	for !rf.killed() {
		<-rf.replicateCh[server]
		if rf.killed() {
			return
		}

		rf.mu.Lock()
		if rf.state != leader {
			rf.mu.Unlock()
			continue
		}
		term := rf.currentTerm
		rf.mu.Unlock()

		go rf.replicateTo(server, term)
	}
}

func (rf *Raft) replicateTo(server int, term int) {
	rf.mu.Lock()

	if rf.state != leader || rf.currentTerm != term {
		rf.mu.Unlock()
		return
	}

	nextIdx := rf.nextIndex[server]

	// If peer is far behind the snapshot, send the snapshot.
	if nextIdx <= rf.lastIncludedIndex {
		args := InstallSnapshotArgs{
			Term:              rf.currentTerm,
			LeaderId:          rf.me,
			LastIncludedIndex: rf.lastIncludedIndex,
			LastIncludedTerm:  rf.lastIncludedTerm,
			Data:              rf.persister.ReadSnapshot(),
		}
		rf.mu.Unlock()

		reply := InstallSnapshotReply{}
		if !rf.sendInstallSnapshot(server, &args, &reply) {
			return
		}

		rf.mu.Lock()
		defer rf.mu.Unlock()
		if reply.Term > rf.currentTerm {
			rf.currentTerm = reply.Term
			rf.votedFor = -1
			rf.state = follower
			rf.persist()
			return
		}
		if rf.state == leader && rf.currentTerm == term {
			if args.LastIncludedIndex+1 > rf.nextIndex[server] {
				rf.nextIndex[server] = args.LastIncludedIndex + 1
			}
			if args.LastIncludedIndex > rf.matchIndex[server] {
				rf.matchIndex[server] = args.LastIncludedIndex
			}
			rf.advanceCommitIndex()
		}
		return
	}

	prevLogIndex := nextIdx - 1
	prevLogTerm := rf.termAt(prevLogIndex)
	entries := make([]LogEntry, len(rf.log[nextIdx-rf.lastIncludedIndex:]))
	copy(entries, rf.log[nextIdx-rf.lastIncludedIndex:])

	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	reply := AppendEntriesReply{}
	if !rf.sendAppendEntries(server, &args, &reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.votedFor = -1
		rf.state = follower
		rf.persist()
		return
	}
	if rf.state != leader || rf.currentTerm != term {
		return
	}

	if reply.Success {
		newMatch := prevLogIndex + len(entries)
		if newMatch > rf.matchIndex[server] {
			rf.matchIndex[server] = newMatch
		}
		rf.nextIndex[server] = rf.matchIndex[server] + 1
		rf.advanceCommitIndex()
	} else {
		// Fast backup using conflict hint.
		if reply.ConflictTerm < 0 {
			rf.nextIndex[server] = reply.ConflictIndex
		} else {
			newNext := reply.ConflictIndex
			for i := rf.lastLogIndex(); i > rf.lastIncludedIndex; i-- {
				if rf.termAt(i) == reply.ConflictTerm {
					newNext = i + 1
					break
				}
			}
			rf.nextIndex[server] = newNext
		}
		if rf.nextIndex[server] < 1 {
			rf.nextIndex[server] = 1
		}
	}
}

// advanceCommitIndex finds the highest N such that a majority has matchIndex >= N
// and log[N].term == currentTerm, then updates commitIndex.
func (rf *Raft) advanceCommitIndex() {
	for n := rf.lastLogIndex(); n > rf.commitIndex && n > rf.lastIncludedIndex; n-- {
		if rf.termAt(n) != rf.currentTerm {
			continue
		}
		count := 1
		for i := range rf.peers {
			if i != rf.me && rf.matchIndex[i] >= n {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
			rf.applyCond.Signal()
			break
		}
	}
}

// ----- Apply goroutine -----

func (rf *Raft) applier() {
	for !rf.killed() {
		rf.mu.Lock()
		for rf.pendingSnapshot == nil && rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}

		if rf.killed() {
			rf.mu.Unlock()
			return
		}

		if rf.pendingSnapshot != nil {
			msg := *rf.pendingSnapshot
			rf.pendingSnapshot = nil
			rf.mu.Unlock()
			rf.applyCh <- msg
			continue
		}

		// Collect committed entries to apply.
		start := rf.lastApplied + 1
		end := rf.commitIndex
		msgs := make([]ApplyMsg, 0, end-start+1)
		for i := start; i <= end; i++ {
			if i <= rf.lastIncludedIndex {
				continue
			}
			e := rf.logAt(i)
			msgs = append(msgs, ApplyMsg{
				CommandValid: true,
				Command:      e.Command,
				CommandIndex: i,
				CommandTerm:  e.Term,
			})
		}
		rf.lastApplied = end
		rf.mu.Unlock()

		for _, msg := range msgs {
			rf.applyCh <- msg
		}
	}
}

// ----- Background tickers -----

func (rf *Raft) electionTicker() {
	for !rf.killed() {
		timeout := randomElectionTimeout()
		time.Sleep(timeout)

		rf.mu.Lock()
		if rf.state != leader && time.Since(rf.lastHeartbeat) >= timeout {
			rf.startElection()
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) heartbeatTicker() {
	for !rf.killed() {
		time.Sleep(heartbeatInterval)

		rf.mu.Lock()
		isLeader := rf.state == leader
		rf.mu.Unlock()

		if isLeader {
			rf.signalReplicate()
		}
	}
}

// ----- Public API -----

// GetState returns this peer's current term and whether it believes it's the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == leader
}

// Start submits a command to be replicated. Returns immediately.
// Returns (index, term, isLeader). If not leader, returns false.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != leader {
		return -1, rf.currentTerm, false
	}

	index := rf.lastLogIndex() + 1
	term := rf.currentTerm
	rf.log = append(rf.log, LogEntry{Command: command, Term: term})
	rf.matchIndex[rf.me] = index
	rf.persist()

	DPrintf("[%d] Start command index=%d term=%d", rf.me, index, term)
	// Signal replication goroutines directly — avoids goroutine explosion.
	rf.signalReplicate()

	return index, term, true
}

// Snapshot tells Raft the application has snapshotted up through index.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.lastIncludedIndex {
		return
	}

	newTerm := rf.termAt(index)
	// Retain entries after the snapshot index; log[0] becomes the dummy for index.
	rf.log = append([]LogEntry{{Term: newTerm}},
		rf.log[index-rf.lastIncludedIndex+1:]...)
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = newTerm

	rf.persistWithSnapshot(snapshot)
}

// CondInstallSnapshot is called by the service after it installs a snapshot.
// Always returns true (modern Raft implementations no longer need this gate).
func (rf *Raft) CondInstallSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) bool {
	return true
}

func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Wake up applier so it can exit.
	rf.applyCond.Signal()
	// Wake up all replication goroutines so they can exit.
	rf.signalReplicate()
}

func (rf *Raft) killed() bool {
	return atomic.LoadInt32(&rf.dead) == 1
}

// Make creates a new Raft peer. applyCh is used to send committed log entries.
func Make(peers []*labrpc.ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.applyCh = applyCh

	rf.votedFor = -1
	rf.state = follower
	rf.lastHeartbeat = time.Now()

	// log[0] is the dummy entry representing an empty snapshot.
	rf.log = []LogEntry{{Term: 0}}
	rf.lastIncludedIndex = 0
	rf.lastIncludedTerm = 0

	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	for i := range rf.nextIndex {
		rf.nextIndex[i] = 1
	}

	rf.applyCond = sync.NewCond(&rf.mu)

	// Initialize per-peer replication channels and start persistent goroutines.
	rf.replicateCh = make([]chan struct{}, len(peers))
	for i := range peers {
		rf.replicateCh[i] = make(chan struct{}, 1)
		if i != me {
			go rf.replicationGoroutine(i)
		}
	}

	rf.readPersist(persister.ReadRaftState())

	// Restore snapshot on restart.
	snapshot := persister.ReadSnapshot()
	if len(snapshot) > 0 && rf.lastIncludedIndex > 0 {
		rf.lastApplied = rf.lastIncludedIndex
		rf.commitIndex = rf.lastIncludedIndex
		rf.pendingSnapshot = &ApplyMsg{
			SnapshotValid: true,
			Snapshot:      snapshot,
			SnapshotTerm:  rf.lastIncludedTerm,
			SnapshotIndex: rf.lastIncludedIndex,
		}
	}

	go rf.electionTicker()
	go rf.heartbeatTicker()
	go rf.applier()

	return rf
}

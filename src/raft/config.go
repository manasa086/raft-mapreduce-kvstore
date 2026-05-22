package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"log"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"raft-mapreduce-kvstore/src/labrpc"
)

func init() {
	log.SetFlags(log.Flags() &^ (log.Ldate | log.Ltime))
}

type config struct {
	mu          sync.Mutex
	t           *testing.T
	finished    int32
	net         *labrpc.Network
	n           int
	rafts       []*Raft
	applyErr    []string
	connected   []bool
	saved       []*Persister
	endnames    [][]string
	logs        []map[int]interface{}
	lastApplied []int
	start       time.Time
	t0          time.Time
	rpcs0       int
	cmds0       int
	bytes0      int64
	maxIndex    int
	maxIndex0   int
	snapshots   bool
}

var ncpu_once sync.Once

func make_config(t *testing.T, n int, unreliable bool, snapshot bool) *config {
	ncpu_once.Do(func() {
		if runtime.NumCPU() < 2 {
			fmt.Printf("warning: only one CPU, which may hide locking bugs\n")
		}
		rand.Seed(time.Now().UnixNano())
	})

	cfg := &config{}
	cfg.t = t
	cfg.net = labrpc.MakeNetwork()
	cfg.n = n
	cfg.applyErr = make([]string, cfg.n)
	cfg.rafts = make([]*Raft, cfg.n)
	cfg.connected = make([]bool, cfg.n)
	cfg.saved = make([]*Persister, cfg.n)
	cfg.endnames = make([][]string, cfg.n)
	cfg.logs = make([]map[int]interface{}, cfg.n)
	cfg.lastApplied = make([]int, cfg.n)
	cfg.start = time.Now()
	cfg.snapshots = snapshot

	cfg.setunreliable(unreliable)
	cfg.net.LongDelays(true)

	applier := cfg.applier
	if snapshot {
		applier = cfg.applierSnap
	}

	for i := 0; i < cfg.n; i++ {
		cfg.logs[i] = map[int]interface{}{}
		cfg.start1(i, applier)
	}

	for i := 0; i < cfg.n; i++ {
		cfg.connect(i)
	}

	return cfg
}

// Applier reads from applyCh and checks that committed entries are consistent.
func (cfg *config) applier(i int, applyCh chan ApplyMsg) {
	for m := range applyCh {
		if m.CommandValid == false {
			// snapshot
			if m.SnapshotValid {
				cfg.mu.Lock()
				cfg.ingestSnap(i, m.Snapshot, m.SnapshotIndex)
				cfg.mu.Unlock()
			}
			continue
		}

		err_msg, prevok := cfg.checkLogs(i, m)
		cfg.mu.Lock()
		if m.CommandIndex > cfg.maxIndex {
			cfg.maxIndex = m.CommandIndex
		}
		cfg.mu.Unlock()
		if prevok && err_msg != "" {
			cfg.mu.Lock()
			cfg.applyErr[i] = err_msg
			cfg.mu.Unlock()
		}
	}
}

const SnapShotInterval = 10

func (cfg *config) applierSnap(i int, applyCh chan ApplyMsg) {
	lastApplied := 0
	for m := range applyCh {
		if m.SnapshotValid {
			cfg.mu.Lock()
			cfg.ingestSnap(i, m.Snapshot, m.SnapshotIndex)
			lastApplied = m.SnapshotIndex
			cfg.mu.Unlock()
			continue
		}

		if m.CommandValid && m.CommandIndex != lastApplied+1 {
			cfg.mu.Lock()
			cfg.applyErr[i] = fmt.Sprintf("server %d applied out of order, expected index %d, got %v",
				i, lastApplied+1, m.CommandIndex)
			cfg.mu.Unlock()
		}

		err_msg, prevok := cfg.checkLogs(i, m)
		cfg.mu.Lock()
		if m.CommandIndex > cfg.maxIndex {
			cfg.maxIndex = m.CommandIndex
		}
		cfg.mu.Unlock()
		if prevok && err_msg != "" {
			cfg.mu.Lock()
			cfg.applyErr[i] = err_msg
			cfg.mu.Unlock()
		}

		if m.CommandValid {
			lastApplied = m.CommandIndex
		}

		if (m.CommandIndex+1)%SnapShotInterval == 0 {
			w := new(bytes.Buffer)
			e := gob.NewEncoder(w)
			cfg.mu.Lock()
			e.Encode(cfg.logs[i])
			cfg.mu.Unlock()
			cfg.rafts[i].Snapshot(m.CommandIndex, w.Bytes())
		}
	}
}

func (cfg *config) ingestSnap(i int, snapshot []byte, index int) {
	if snapshot == nil {
		log.Fatalf("nil snapshot")
	}
	r := bytes.NewBuffer(snapshot)
	d := gob.NewDecoder(r)
	var logs map[int]interface{}
	if d.Decode(&logs) != nil {
		log.Fatalf("snapshot decode error")
	}
	cfg.logs[i] = logs
	cfg.lastApplied[i] = index
}

func (cfg *config) checkLogs(i int, m ApplyMsg) (string, bool) {
	err_msg := ""
	v := m.Command
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	prevok := true
	for j := 0; j < cfg.n; j++ {
		if old, oldok := cfg.logs[j][m.CommandIndex]; oldok && old != v {
			err_msg = fmt.Sprintf("commit index=%v server=%v %v != server=%v %v",
				m.CommandIndex, i, m.Command, j, old)
		}
	}
	_, prevok = cfg.logs[i][m.CommandIndex-1]
	cfg.logs[i][m.CommandIndex] = v
	if m.CommandIndex > cfg.lastApplied[i] {
		cfg.lastApplied[i] = m.CommandIndex
	}
	return err_msg, prevok
}

// start or re-start a Raft peer.
func (cfg *config) start1(i int, applier func(int, chan ApplyMsg)) {
	cfg.crash1(i)

	cfg.endnames[i] = make([]string, cfg.n)
	for j := 0; j < cfg.n; j++ {
		cfg.endnames[i][j] = randstring(20)
	}

	ends := make([]*labrpc.ClientEnd, cfg.n)
	for j := 0; j < cfg.n; j++ {
		ends[j] = cfg.net.MakeEnd(cfg.endnames[i][j])
		cfg.net.Connect(cfg.endnames[i][j], j)
		cfg.net.Enable(cfg.endnames[i][j], cfg.connected[i])
	}

	cfg.mu.Lock()
	cfg.lastApplied[i] = 0
	if cfg.saved[i] != nil {
		cfg.saved[i] = cfg.saved[i].Copy()
	} else {
		cfg.saved[i] = MakePersister()
	}
	cfg.mu.Unlock()

	applyCh := make(chan ApplyMsg)

	rf := Make(ends, i, cfg.saved[i], applyCh)

	cfg.mu.Lock()
	cfg.rafts[i] = rf
	cfg.mu.Unlock()

	go applier(i, applyCh)

	svc := labrpc.MakeService(rf)
	srv := labrpc.MakeServer()
	srv.AddService(svc)
	cfg.net.AddServer(i, srv)
}

func (cfg *config) checkTimeout() {
	if !cfg.t.Failed() && time.Since(cfg.start) > 120*time.Second {
		cfg.t.Fatal("test took longer than 120 seconds")
	}
}

func (cfg *config) checkFinished() bool {
	z := atomic.LoadInt32(&cfg.finished)
	return z != 0
}

func (cfg *config) cleanup() {
	atomic.StoreInt32(&cfg.finished, 1)
	for i := 0; i < cfg.n; i++ {
		if cfg.rafts[i] != nil {
			cfg.rafts[i].Kill()
		}
	}
	cfg.net.Cleanup()
	cfg.checkTimeout()
}

func (cfg *config) connect(i int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	cfg.connected[i] = true
	// Only enable links where both endpoints are connected.
	for j := 0; j < cfg.n; j++ {
		if cfg.connected[j] {
			if cfg.endnames[i] != nil {
				cfg.net.Enable(cfg.endnames[i][j], true)
			}
			if cfg.endnames[j] != nil {
				cfg.net.Enable(cfg.endnames[j][i], true)
			}
		}
	}
}

func (cfg *config) disconnect(i int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	cfg.connected[i] = false
	for j := 0; j < cfg.n; j++ {
		if cfg.endnames[i] != nil {
			cfg.net.Enable(cfg.endnames[i][j], false)
		}
		if cfg.endnames[j] != nil {
			cfg.net.Enable(cfg.endnames[j][i], false)
		}
	}
}

func (cfg *config) rpcCount(server int) int {
	return cfg.net.GetCount(server)
}

func (cfg *config) rpcTotal() int {
	return cfg.net.GetTotalCount()
}

func (cfg *config) setunreliable(unrel bool) {
	cfg.net.Reliable(!unrel)
}

func (cfg *config) bytesTotal() int64 {
	return cfg.net.GetTotalBytes()
}

func (cfg *config) setlongreordering(v bool) {
	cfg.net.LongReordering(v)
}

// checkOneLeader waits for a leader to be elected and returns its index.
func (cfg *config) checkOneLeader() int {
	for iters := 0; iters < 10; iters++ {
		ms := 450 + (rand.Int63() % 100)
		time.Sleep(time.Duration(ms) * time.Millisecond)

		leaders := make(map[int][]int)
		for i := 0; i < cfg.n; i++ {
			if cfg.connected[i] {
				if term, leader := cfg.rafts[i].GetState(); leader {
					leaders[term] = append(leaders[term], i)
				}
			}
		}

		lastTermWithLeader := -1
		for term, ls := range leaders {
			if len(ls) > 1 {
				cfg.t.Fatalf("term %d has %d (>1) leaders", term, len(ls))
			}
			if term > lastTermWithLeader {
				lastTermWithLeader = term
			}
		}
		if len(leaders) != 0 {
			return leaders[lastTermWithLeader][0]
		}
	}
	cfg.t.Fatalf("expected one leader, got none")
	return -1
}

// checkTerms verifies all connected nodes agree on a term.
func (cfg *config) checkTerms() int {
	term := -1
	for i := 0; i < cfg.n; i++ {
		if cfg.connected[i] {
			t, _ := cfg.rafts[i].GetState()
			if term == -1 {
				term = t
			} else if term != t {
				cfg.t.Fatalf("servers disagree on term")
			}
		}
	}
	return term
}

// checkNoLeader verifies no connected server thinks it's the leader.
func (cfg *config) checkNoLeader() {
	for i := 0; i < cfg.n; i++ {
		if cfg.connected[i] {
			_, isLeader := cfg.rafts[i].GetState()
			if isLeader {
				cfg.t.Fatalf("expected no leader, but %v claims to be leader", i)
			}
		}
	}
}

// nCommitted counts servers that have applied the entry at index.
func (cfg *config) nCommitted(index int) (int, interface{}) {
	count := 0
	var cmd interface{}
	for i := 0; i < cfg.n; i++ {
		if cfg.applyErr[i] != "" {
			cfg.t.Fatal(cfg.applyErr[i])
		}
		cfg.mu.Lock()
		cmd1, ok := cfg.logs[i][index]
		cfg.mu.Unlock()
		if ok {
			if count > 0 && cmd != cmd1 {
				cfg.t.Fatalf("committed values do not match: index %v, %v, %v", index, cmd, cmd1)
			}
			count++
			cmd = cmd1
		}
	}
	return count, cmd
}

// wait polls until n servers have applied the command at index (or timeout).
func (cfg *config) wait(index int, n int, startTerm int) interface{} {
	to := 10 * time.Millisecond
	for iters := 0; iters < 30; iters++ {
		nd, _ := cfg.nCommitted(index)
		if nd >= n {
			break
		}
		time.Sleep(to)
		if to < time.Second {
			to *= 2
		}
		if startTerm > -1 {
			for _, r := range cfg.rafts {
				if t, _ := r.GetState(); t > startTerm {
					return -1
				}
			}
		}
	}
	nd, cmd := cfg.nCommitted(index)
	if nd < n {
		cfg.t.Fatalf("only %d decided for index %d; wanted %d", nd, index, n)
	}
	return cmd
}

// one starts a command and waits for it to commit on n servers.
func (cfg *config) one(cmd interface{}, expectedServers int, retry bool) int {
	t0 := time.Now()
	starts := 0
	for time.Since(t0) < 10*time.Second {
		index := -1
		for si := 0; si < cfg.n; si++ {
			starts = (starts + 1) % cfg.n
			var rf *Raft
			cfg.mu.Lock()
			if cfg.connected[starts] {
				rf = cfg.rafts[starts]
			}
			cfg.mu.Unlock()
			if rf != nil {
				index1, _, ok := rf.Start(cmd)
				if ok {
					index = index1
					break
				}
			}
		}

		if index != -1 {
			t1 := time.Now()
			for time.Since(t1) < 2*time.Second {
				nd, cmd1 := cfg.nCommitted(index)
				if nd > 0 && nd >= expectedServers {
					if cmd1 == cmd {
						return index
					}
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !retry {
				cfg.t.Fatalf("one(%v) failed to reach agreement", cmd)
			}
		} else {
			time.Sleep(50 * time.Millisecond)
		}
	}
	cfg.t.Fatalf("one(%v): no agreement reached", cmd)
	return -1
}

func (cfg *config) crash1(i int) {
	cfg.disconnect(i)
	cfg.net.DeleteServer(i)

	cfg.mu.Lock()
	defer cfg.mu.Unlock()

	if cfg.saved[i] != nil {
		cfg.saved[i] = cfg.saved[i].Copy()
	}

	rf := cfg.rafts[i]
	if rf != nil {
		cfg.mu.Unlock()
		rf.Kill()
		cfg.mu.Lock()
		cfg.rafts[i] = nil
	}

	if cfg.saved[i] != nil {
		raftlog := cfg.saved[i].ReadRaftState()
		snapshot := cfg.saved[i].ReadSnapshot()
		cfg.saved[i] = MakePersister()
		cfg.saved[i].SaveStateAndSnapshot(raftlog, snapshot)
	}
}

func randstring(n int) string {
	b := make([]byte, 2*n)
	_, err := rand.Read(b)
	if err != nil {
		panic("rand.Read failed")
	}
	s := fmt.Sprintf("%x", b)
	return s[0:n]
}

func makeSeed() int64 {
	return time.Now().UnixNano()
}

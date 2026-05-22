package kvraft

import (
	"fmt"
	"io/ioutil"
	"log"
	"math/rand"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"raft-mapreduce-kvstore/src/labrpc"
	"raft-mapreduce-kvstore/src/raft"
)

func init() {
	log.SetFlags(log.Flags() &^ (log.Ldate | log.Ltime))
	// suppress ioutil deprecation in older Go versions
	_ = ioutil.Discard
}

type config struct {
	mu           sync.Mutex
	t            *testing.T
	net          *labrpc.Network
	n            int
	kvservers    []*KVServer
	saved        []*raft.Persister
	endnames     [][]string
	clerks       map[*Clerk][]string
	nextClientId int
	maxraftstate int
	start        time.Time
	t0           time.Time
	rpcs0        int
	ops          int32
}

func make_config(t *testing.T, n int, unreliable bool, maxraftstate int) *config {
	runtime.GOMAXPROCS(4)
	cfg := &config{}
	cfg.t = t
	cfg.net = labrpc.MakeNetwork()
	cfg.n = n
	cfg.kvservers = make([]*KVServer, n)
	cfg.saved = make([]*raft.Persister, n)
	cfg.endnames = make([][]string, n)
	cfg.clerks = make(map[*Clerk][]string)
	cfg.nextClientId = n + 1000
	cfg.maxraftstate = maxraftstate
	cfg.start = time.Now()

	for i := 0; i < n; i++ {
		cfg.StartServer(i)
	}
	cfg.ConnectAll()
	cfg.net.Reliable(!unreliable)

	return cfg
}

func (cfg *config) StartServer(i int) {
	cfg.mu.Lock()
	cfg.endnames[i] = make([]string, cfg.n)
	for j := 0; j < cfg.n; j++ {
		cfg.endnames[i][j] = randstring(20)
	}
	ends := make([]*labrpc.ClientEnd, cfg.n)
	for j := 0; j < cfg.n; j++ {
		ends[j] = cfg.net.MakeEnd(cfg.endnames[i][j])
		cfg.net.Connect(cfg.endnames[i][j], j)
		cfg.net.Enable(cfg.endnames[i][j], true)
	}
	if cfg.saved[i] != nil {
		cfg.saved[i] = cfg.saved[i].Copy()
	} else {
		cfg.saved[i] = raft.MakePersister()
	}
	cfg.mu.Unlock()

	kv := StartKVServer(ends, i, cfg.saved[i], cfg.maxraftstate)
	cfg.mu.Lock()
	cfg.kvservers[i] = kv
	cfg.mu.Unlock()

	// Register both KV and Raft services on the same server.
	kvSvc := labrpc.MakeService(kv)
	raftSvc := labrpc.MakeService(kv.rf)
	srv := labrpc.MakeServer()
	srv.AddService(kvSvc)
	srv.AddService(raftSvc)
	cfg.net.AddServer(i, srv)
}

func (cfg *config) cleanup() {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for i := 0; i < cfg.n; i++ {
		if cfg.kvservers[i] != nil {
			cfg.kvservers[i].Kill()
		}
	}
	cfg.net.Cleanup()
	cfg.checkTimeout()
}

func (cfg *config) checkTimeout() {
	if !cfg.t.Failed() && time.Since(cfg.start) > 120*time.Second {
		cfg.t.Fatal("test took longer than 120 seconds")
	}
}

func (cfg *config) begin(description string) {
	fmt.Printf("%s ...\n", description)
	cfg.t0 = time.Now()
	cfg.rpcs0 = cfg.net.GetTotalCount()
	cfg.ops = 0
}

func (cfg *config) end() {
	cfg.checkTimeout()
	if cfg.t.Failed() == false {
		t := time.Since(cfg.t0).Seconds()
		nrpc := cfg.net.GetTotalCount() - cfg.rpcs0
		ops := atomic.LoadInt32(&cfg.ops)
		fmt.Printf("  ... Passed --")
		fmt.Printf("  %4.1f  %d %4d %4d\n", t, cfg.n, nrpc, ops)
	}
}

func (cfg *config) ConnectAll() {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for i := 0; i < cfg.n; i++ {
		cfg.connectUnlocked(i)
	}
}

func (cfg *config) connectUnlocked(i int) {
	for j := 0; j < cfg.n; j++ {
		cfg.net.Enable(cfg.endnames[i][j], true)
		if cfg.endnames[j] != nil {
			cfg.net.Enable(cfg.endnames[j][i], true)
		}
	}
}

func (cfg *config) ShutdownServer(i int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()

	// disable all endpoints for server i
	for j := 0; j < cfg.n; j++ {
		if cfg.endnames[j] != nil {
			cfg.net.Enable(cfg.endnames[j][i], false)
		}
	}

	if cfg.kvservers[i] != nil {
		cfg.kvservers[i].Kill()
		cfg.kvservers[i] = nil
	}
	if cfg.saved[i] != nil {
		cfg.saved[i] = cfg.saved[i].Copy()
	}
}

func (cfg *config) RestartServer(i int) {
	cfg.StartServer(i)
	cfg.mu.Lock()
	cfg.connectUnlocked(i)
	cfg.mu.Unlock()
}

func (cfg *config) Leader() (bool, int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for i := 0; i < cfg.n; i++ {
		_, isLeader := cfg.kvservers[i].rf.GetState()
		if isLeader {
			return true, i
		}
	}
	return false, 0
}

func (cfg *config) MakeClient() *Clerk {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()

	ends := make([]*labrpc.ClientEnd, cfg.n)
	endnames := make([]string, cfg.n)
	for j := 0; j < cfg.n; j++ {
		endnames[j] = randstring(20)
		ends[j] = cfg.net.MakeEnd(endnames[j])
		cfg.net.Connect(endnames[j], j)
		cfg.net.Enable(endnames[j], true)
	}
	ck := MakeClerk(ends)
	cfg.clerks[ck] = endnames
	cfg.nextClientId++
	return ck
}

func (cfg *config) DeleteClient(ck *Clerk) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	v := cfg.clerks[ck]
	for i := 0; i < len(v); i++ {
		os.Remove(v[i])
	}
	delete(cfg.clerks, ck)
}

func (cfg *config) ConnectClient(ck *Clerk, to []int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	endnames := cfg.clerks[ck]
	for j := 0; j < cfg.n; j++ {
		cfg.net.Enable(endnames[j], false)
	}
	for _, s := range to {
		cfg.net.Enable(endnames[s], true)
	}
}

func (cfg *config) DisconnectClient(ck *Clerk, from []int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	endnames := cfg.clerks[ck]
	for _, s := range from {
		cfg.net.Enable(endnames[s], false)
	}
}

func (cfg *config) All() []int {
	all := make([]int, cfg.n)
	for i := 0; i < cfg.n; i++ {
		all[i] = i
	}
	return all
}

func (cfg *config) get(ck *Clerk, key string) string {
	v := ck.Get(key)
	atomic.AddInt32(&cfg.ops, 1)
	return v
}

func (cfg *config) put(ck *Clerk, key string, value string) {
	ck.Put(key, value)
	atomic.AddInt32(&cfg.ops, 1)
}

func (cfg *config) append(ck *Clerk, key string, value string) {
	ck.Append(key, value)
	atomic.AddInt32(&cfg.ops, 1)
}

func randstring(n int) string {
	b := make([]byte, 2*n)
	rand.Read(b)
	s := fmt.Sprintf("%x", b)
	return s[0:n]
}

func makeSeed() int64 {
	return time.Now().UnixNano()
}

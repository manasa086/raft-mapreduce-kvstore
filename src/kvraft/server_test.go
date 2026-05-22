package kvraft

import (
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- 4A: Basic correctness ----

func TestBasic4A(t *testing.T) {
	servers := 5
	cfg := make_config(t, servers, false, -1)
	defer cfg.cleanup()

	cfg.begin("Test (4A): one client")
	ck := cfg.MakeClient()

	cfg.put(ck, "x", "0")
	cfg.append(ck, "x", "1")
	check(t, ck, "x", "01")
	cfg.put(ck, "y", "")
	cfg.append(ck, "y", "1")
	cfg.append(ck, "y", "2")
	check(t, ck, "y", "12")
	check(t, ck, "x", "01")

	cfg.end()
}

func TestSpeed4A(t *testing.T) {
	servers := 3
	cfg := make_config(t, servers, false, -1)
	defer cfg.cleanup()

	cfg.begin("Test (4A): ops complete fast enough")
	ck := cfg.MakeClient()
	cfg.put(ck, "x", "0")

	start := time.Now()
	for i := 0; i < 1000; i++ {
		cfg.append(ck, "x", "x")
	}
	dur := time.Since(start)

	v := cfg.get(ck, "x")
	if len(v) != 1001 {
		t.Fatalf("wrong value length: got %d, want 1001", len(v))
	}
	if dur > 7*time.Second {
		t.Fatalf("1000 ops took too long: %v", dur)
	}
	cfg.end()
}

func TestConcurrent4A(t *testing.T) {
	servers := 5
	cfg := make_config(t, servers, false, -1)
	defer cfg.cleanup()

	cfg.begin("Test (4A): concurrent clients")

	ck := cfg.MakeClient()
	cfg.put(ck, "x", "")

	nclients := 5
	var mu sync.Mutex
	results := make([]string, nclients)
	var wg sync.WaitGroup
	for i := 0; i < nclients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cki := cfg.MakeClient()
			v := strconv.Itoa(i)
			cfg.append(cki, "x", v)
			mu.Lock()
			results[i] = v
			mu.Unlock()
		}(i)
	}
	wg.Wait()

	v := cfg.get(ck, "x")
	for i := 0; i < nclients; i++ {
		if !strings.Contains(v, results[i]) {
			t.Fatalf("missing value %v in result %v", results[i], v)
		}
	}

	cfg.end()
}

func TestUnreliable4A(t *testing.T) {
	servers := 5
	cfg := make_config(t, servers, true, -1)
	defer cfg.cleanup()

	cfg.begin("Test (4A): unreliable net, many clients")

	nclients := 5
	var done int32
	var wg sync.WaitGroup
	for i := 0; i < nclients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cki := cfg.MakeClient()
			for atomic.LoadInt32(&done) == 0 {
				k := strconv.Itoa(rand.Int() % 5)
				cfg.put(cki, k, strconv.Itoa(i))
			}
		}(i)
	}

	time.Sleep(3 * time.Second)
	atomic.StoreInt32(&done, 1)
	wg.Wait()

	cfg.end()
}

// ---- 4B: Fault tolerance ----

func TestOnePartition4B(t *testing.T) {
	servers := 5
	cfg := make_config(t, servers, false, -1)
	defer cfg.cleanup()

	cfg.begin("Test (4B): progress in majority partition, minority blocked")

	ck := cfg.MakeClient()
	cfg.put(ck, "1", "13")

	leader := cfg.checkOneLeader()
	maj := []int{leader, (leader + 1) % servers, (leader + 2) % servers}
	min := []int{(leader + 3) % servers, (leader + 4) % servers}
	cfg.partition(maj, min)

	// Majority can still commit.
	cfg.put(ck, "1", "15")
	check(t, ck, "1", "15")

	// Minority client is stuck — run in goroutine to avoid blocking.
	ck1 := cfg.MakeClient()
	cfg.ConnectClient(ck1, min)
	var minDone int32
	go func() {
		ck1.Put("1", "99") // this will block until partition heals
		atomic.StoreInt32(&minDone, 1)
	}()

	// Majority partition should not be affected.
	time.Sleep(300 * time.Millisecond)
	check(t, ck, "1", "15")
	if atomic.LoadInt32(&minDone) != 0 {
		t.Fatalf("minority client should be blocked")
	}

	// Heal the partition — minority client should now complete.
	cfg.partitionAll()

	// Wait for the minority client's Put to complete (up to 5s).
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if atomic.LoadInt32(&minDone) != 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if atomic.LoadInt32(&minDone) == 0 {
		t.Fatalf("minority client Put did not complete after partition healed")
	}

	// Cluster should still be functional.
	cfg.put(ck, "1", "done")
	check(t, ck, "1", "done")
	cfg.end()
}

func TestManyPartitionsManyClients4B(t *testing.T) {
	servers := 5
	cfg := make_config(t, servers, false, -1)
	defer cfg.cleanup()

	cfg.begin("Test (4B): completion after heal, many partitions and many clients")

	nclients := 5
	cks := make([]*Clerk, nclients)
	for i := 0; i < nclients; i++ {
		cks[i] = cfg.MakeClient()
	}

	var done int32
	var wg sync.WaitGroup
	for i := 0; i < nclients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for atomic.LoadInt32(&done) == 0 {
				cfg.put(cks[i], strconv.Itoa(i), strconv.Itoa(rand.Int()))
			}
		}(i)
	}

	for iters := 0; iters < 5; iters++ {
		a := rand.Int() % servers
		b := (a + 1 + rand.Int()%(servers-1)) % servers
		cfg.partition([]int{a, b}, cfg.others([]int{a, b}))
		time.Sleep(300 * time.Millisecond)
		cfg.partitionAll()
		time.Sleep(300 * time.Millisecond)
	}

	atomic.StoreInt32(&done, 1)
	wg.Wait()

	cfg.end()
}

// ---- 4C: Persistence ----

func TestPersistConcurrent4C(t *testing.T) {
	servers := 5
	cfg := make_config(t, servers, false, -1)
	defer cfg.cleanup()

	cfg.begin("Test (4C): persistence with concurrent clients")

	nclients := 5
	cks := make([]*Clerk, nclients)
	for i := 0; i < nclients; i++ {
		cks[i] = cfg.MakeClient()
	}

	var wg sync.WaitGroup
	var done int32
	for i := 0; i < nclients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for atomic.LoadInt32(&done) == 0 {
				cfg.put(cks[i], strconv.Itoa(i), strconv.Itoa(rand.Int()))
			}
		}(i)
	}

	for iters := 0; iters < 5; iters++ {
		time.Sleep(500 * time.Millisecond)
		leader := cfg.checkOneLeader()
		cfg.ShutdownServer(leader)
		cfg.RestartServer(leader)
	}

	atomic.StoreInt32(&done, 1)
	wg.Wait()

	cfg.end()
}

func TestPersistConcurrentUnreliable4C(t *testing.T) {
	servers := 5
	cfg := make_config(t, servers, true, -1)
	defer cfg.cleanup()

	cfg.begin("Test (4C): persistence with concurrent clients (unreliable)")

	nclients := 5
	cks := make([]*Clerk, nclients)
	for i := 0; i < nclients; i++ {
		cks[i] = cfg.MakeClient()
	}

	var done int32
	var wg sync.WaitGroup
	for i := 0; i < nclients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for atomic.LoadInt32(&done) == 0 {
				cfg.put(cks[i], strconv.Itoa(i), strconv.Itoa(rand.Int()))
			}
		}(i)
	}

	for iters := 0; iters < 5; iters++ {
		time.Sleep(500 * time.Millisecond)
		leader := cfg.checkOneLeader()
		cfg.ShutdownServer(leader)
		cfg.RestartServer(leader)
	}

	atomic.StoreInt32(&done, 1)
	wg.Wait()

	cfg.end()
}

// ---- 4D: Snapshots ----

func TestSnapshotBasic4D(t *testing.T) {
	servers := 3
	cfg := make_config(t, servers, false, 1000)
	defer cfg.cleanup()

	cfg.begin("Test (4D): snapshots basic")

	ck := cfg.MakeClient()

	cfg.put(ck, "k", "v0")
	for i := 0; i < 100; i++ {
		cfg.append(ck, "k", fmt.Sprintf("%04d", i))
	}
	expected := cfg.get(ck, "k")

	// Crash all servers and restart — they should recover from snapshots.
	for i := 0; i < servers; i++ {
		cfg.ShutdownServer(i)
	}
	for i := 0; i < servers; i++ {
		cfg.RestartServer(i)
	}
	time.Sleep(RaftStabilizeTimeout)

	got := cfg.get(ck, "k")
	if got != expected {
		t.Fatalf("after restart: got %q, want %q", got, expected)
	}

	cfg.end()
}

func TestSnapshotInstall4D(t *testing.T) {
	servers := 3
	cfg := make_config(t, servers, false, 1000)
	defer cfg.cleanup()

	cfg.begin("Test (4D): install snapshot, disconnect a server then reconnect")

	ck := cfg.MakeClient()

	cfg.put(ck, "x", "0")
	leader := cfg.checkOneLeader()
	cfg.ShutdownServer((leader + 1) % servers)

	for i := 0; i < 50; i++ {
		cfg.append(ck, "x", strconv.Itoa(i))
	}

	cfg.RestartServer((leader + 1) % servers)
	time.Sleep(RaftStabilizeTimeout)
	cfg.put(ck, "x", "done")
	check(t, ck, "x", "done")

	cfg.end()
}

func TestSnapshotManyClients4D(t *testing.T) {
	servers := 5
	cfg := make_config(t, servers, false, 500)
	defer cfg.cleanup()

	cfg.begin("Test (4D): snapshots, many clients")

	nclients := 10
	cks := make([]*Clerk, nclients)
	for i := 0; i < nclients; i++ {
		cks[i] = cfg.MakeClient()
	}

	var done int32
	var wg sync.WaitGroup
	for i := 0; i < nclients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for atomic.LoadInt32(&done) == 0 {
				cfg.put(cks[i], strconv.Itoa(i), strconv.Itoa(rand.Int()))
			}
		}(i)
	}

	time.Sleep(3 * time.Second)
	atomic.StoreInt32(&done, 1)
	wg.Wait()

	cfg.end()
}

// ---- helpers ----

const RaftStabilizeTimeout = time.Second

func check(t *testing.T, ck *Clerk, key string, value string) {
	v := ck.Get(key)
	if v != value {
		t.Fatalf("Get(%v): expected:\n%v\nreceived:\n%v", key, value, v)
	}
}

func (cfg *config) checkOneLeader() int {
	for iters := 0; iters < 10; iters++ {
		time.Sleep(500 * time.Millisecond)
		cfg.mu.Lock()
		leaders := []int{}
		for i := 0; i < cfg.n; i++ {
			if cfg.kvservers[i] != nil {
				_, isLeader := cfg.kvservers[i].rf.GetState()
				if isLeader {
					leaders = append(leaders, i)
				}
			}
		}
		cfg.mu.Unlock()
		if len(leaders) == 1 {
			return leaders[0]
		}
	}
	cfg.t.Fatalf("no single leader")
	return -1
}

func (cfg *config) partition(a []int, b []int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for _, i := range a {
		for _, j := range b {
			if cfg.endnames[i] != nil {
				cfg.net.Enable(cfg.endnames[i][j], false)
			}
			if cfg.endnames[j] != nil {
				cfg.net.Enable(cfg.endnames[j][i], false)
			}
		}
	}
	// Enable intra-partition links.
	for _, grp := range [][]int{a, b} {
		for _, i := range grp {
			for _, j := range grp {
				if i != j {
					if cfg.endnames[i] != nil {
						cfg.net.Enable(cfg.endnames[i][j], true)
					}
					if cfg.endnames[j] != nil {
						cfg.net.Enable(cfg.endnames[j][i], true)
					}
				}
			}
		}
	}
}

func (cfg *config) partitionAll() {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for i := 0; i < cfg.n; i++ {
		for j := 0; j < cfg.n; j++ {
			if cfg.endnames[i] != nil {
				cfg.net.Enable(cfg.endnames[i][j], true)
			}
			if cfg.endnames[j] != nil {
				cfg.net.Enable(cfg.endnames[j][i], true)
			}
		}
	}
	// Also re-enable all client endpoints.
	cfg.mu.Unlock()
	for _, ck := range cfg.allClerks() {
		cfg.reconnectClient(ck)
	}
	cfg.mu.Lock()
}

func (cfg *config) allClerks() []*Clerk {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	cks := make([]*Clerk, 0)
	for ck := range cfg.clerks {
		cks = append(cks, ck)
	}
	return cks
}

func (cfg *config) reconnectClient(ck *Clerk) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	endnames := cfg.clerks[ck]
	for j := 0; j < cfg.n; j++ {
		cfg.net.Enable(endnames[j], true)
	}
}

func (cfg *config) others(excluded []int) []int {
	excl := map[int]bool{}
	for _, x := range excluded {
		excl[x] = true
	}
	res := []int{}
	for i := 0; i < cfg.n; i++ {
		if !excl[i] {
			res = append(res, i)
		}
	}
	return res
}

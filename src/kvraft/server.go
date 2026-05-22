// Fault-tolerant key-value store built on top of Raft.
// Guarantees linearizability via Raft ordering + per-client deduplication.

package kvraft

import (
	"bytes"
	"encoding/gob"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"raft-mapreduce-kvstore/src/labrpc"
	"raft-mapreduce-kvstore/src/raft"
)

const (
	opTimeout = 500 * time.Millisecond
	Debug     = false
)

func DPrintf(format string, a ...interface{}) {
	if Debug {
		log.Printf(format, a...)
	}
}

// Op is a command submitted to Raft.
type Op struct {
	Type     string // "Get", "Put", "Append"
	Key      string
	Value    string
	ClientID int64
	SeqNo    int
}

// opResult is placed on the per-index wait channel when an op is applied.
type opResult struct {
	value string
	err   Err
}

// KVServer is a single key-value server backed by a Raft peer.
type KVServer struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	dead    int32

	maxraftstate int
	persister    *raft.Persister

	// KV state machine.
	data      map[string]string
	lastSeqNo map[int64]int    // highest seqNo applied per client
	lastValue map[int64]string // value returned for last op per client (for dedup)

	// Per-Raft-index channel, used by the RPC handler to wait for apply.
	waiting     map[int]chan opResult
	lastApplied int
}

func (kv *KVServer) Get(args *GetArgs, reply *GetReply) {
	op := Op{Type: "Get", Key: args.Key, ClientID: args.ClientID, SeqNo: args.SeqNo}
	reply.Err, reply.Value = kv.submitOp(op)
}

func (kv *KVServer) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	op := Op{Type: args.Op, Key: args.Key, Value: args.Value, ClientID: args.ClientID, SeqNo: args.SeqNo}
	reply.Err, _ = kv.submitOp(op)
}

// submitOp submits op to Raft and waits for it to be applied (or a timeout).
func (kv *KVServer) submitOp(op Op) (Err, string) {
	index, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		return ErrWrongLeader, ""
	}

	kv.mu.Lock()
	ch := make(chan opResult, 1)
	kv.waiting[index] = ch
	kv.mu.Unlock()

	defer func() {
		kv.mu.Lock()
		delete(kv.waiting, index)
		kv.mu.Unlock()
	}()

	select {
	case res := <-ch:
		return res.err, res.value
	case <-time.After(opTimeout):
		return ErrWrongLeader, ""
	}
}

// applyLoop reads from applyCh and applies committed entries to the state machine.
func (kv *KVServer) applyLoop() {
	for !kv.killed() {
		msg := <-kv.applyCh

		if msg.SnapshotValid {
			kv.mu.Lock()
			kv.installSnapshot(msg.Snapshot)
			kv.lastApplied = msg.SnapshotIndex
			kv.mu.Unlock()
			continue
		}

		if !msg.CommandValid {
			continue
		}

		op, ok := msg.Command.(Op)
		if !ok {
			continue
		}

		kv.mu.Lock()

		var res opResult

		if op.Type == "Get" {
			// Gets are always executed (idempotent, but we still dedup for linearizability).
			if kv.lastSeqNo[op.ClientID] >= op.SeqNo {
				res = opResult{value: kv.lastValue[op.ClientID], err: OK}
			} else {
				v, ok := kv.data[op.Key]
				if ok {
					res = opResult{value: v, err: OK}
				} else {
					res = opResult{value: "", err: ErrNoKey}
				}
				kv.lastSeqNo[op.ClientID] = op.SeqNo
				kv.lastValue[op.ClientID] = res.value
			}
		} else {
			// Put or Append — execute only if not a duplicate.
			if kv.lastSeqNo[op.ClientID] >= op.SeqNo {
				res = opResult{err: OK}
			} else {
				switch op.Type {
				case "Put":
					kv.data[op.Key] = op.Value
				case "Append":
					kv.data[op.Key] += op.Value
				}
				kv.lastSeqNo[op.ClientID] = op.SeqNo
				kv.lastValue[op.ClientID] = ""
				res = opResult{err: OK}
			}
		}

		kv.lastApplied = msg.CommandIndex

		// Notify waiting RPC handler, if any.
		if ch, ok := kv.waiting[msg.CommandIndex]; ok {
			ch <- res
		}

		// Snapshot if Raft log is getting too large.
		if kv.maxraftstate > 0 && kv.persister.RaftStateSize() >= kv.maxraftstate {
			kv.takeSnapshot(msg.CommandIndex)
		}

		kv.mu.Unlock()
	}
}

// takeSnapshot encodes the KV state and tells Raft to snapshot up through index.
// Must be called with kv.mu held.
func (kv *KVServer) takeSnapshot(index int) {
	w := new(bytes.Buffer)
	e := gob.NewEncoder(w)
	e.Encode(kv.data)
	e.Encode(kv.lastSeqNo)
	e.Encode(kv.lastValue)
	kv.rf.Snapshot(index, w.Bytes())
}

// installSnapshot restores KV state from a snapshot.
// Must be called with kv.mu held.
func (kv *KVServer) installSnapshot(snapshot []byte) {
	if len(snapshot) == 0 {
		return
	}
	r := bytes.NewBuffer(snapshot)
	d := gob.NewDecoder(r)
	var data map[string]string
	var lastSeqNo map[int64]int
	var lastValue map[int64]string
	if d.Decode(&data) != nil || d.Decode(&lastSeqNo) != nil || d.Decode(&lastValue) != nil {
		log.Panicf("kvserver %d: failed to decode snapshot", kv.me)
	}
	kv.data = data
	kv.lastSeqNo = lastSeqNo
	kv.lastValue = lastValue
}

func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.rf.Kill()
}

func (kv *KVServer) killed() bool {
	return atomic.LoadInt32(&kv.dead) == 1
}

// StartKVServer starts a KV server. maxraftstate is the max Raft log size in bytes;
// -1 means no snapshotting.
func StartKVServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int) *KVServer {
	gob.Register(Op{})

	kv := &KVServer{
		me:           me,
		maxraftstate: maxraftstate,
		persister:    persister,
		applyCh:      make(chan raft.ApplyMsg),
		data:         make(map[string]string),
		lastSeqNo:    make(map[int64]int),
		lastValue:    make(map[int64]string),
		waiting:      make(map[int]chan opResult),
	}

	kv.rf = raft.Make(servers, me, persister, kv.applyCh)

	// Restore snapshot if one exists.
	snapshot := persister.ReadSnapshot()
	if len(snapshot) > 0 {
		kv.installSnapshot(snapshot)
	}

	go kv.applyLoop()

	return kv
}

package kvraft

import (
	"crypto/rand"
	"math/big"
	"time"

	"raft-mapreduce-kvstore/src/labrpc"
)

// Clerk is a KV store client. It retries RPCs until one succeeds.
type Clerk struct {
	servers  []*labrpc.ClientEnd
	leader   int
	clientID int64
	seqNo    int
}

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	return bigx.Int64()
}

func MakeClerk(servers []*labrpc.ClientEnd) *Clerk {
	ck := &Clerk{
		servers:  servers,
		leader:   0,
		clientID: nrand(),
		seqNo:    0,
	}
	return ck
}

func (ck *Clerk) Get(key string) string {
	ck.seqNo++
	args := GetArgs{Key: key, ClientID: ck.clientID, SeqNo: ck.seqNo}
	for {
		reply := GetReply{}
		ok := ck.servers[ck.leader].Call("KVServer.Get", &args, &reply)
		if ok && (reply.Err == OK || reply.Err == ErrNoKey) {
			return reply.Value
		}
		ck.leader = (ck.leader + 1) % len(ck.servers)
		time.Sleep(10 * time.Millisecond)
	}
}

func (ck *Clerk) Put(key string, value string) {
	ck.PutAppend(key, value, "Put")
}

func (ck *Clerk) Append(key string, value string) {
	ck.PutAppend(key, value, "Append")
}

func (ck *Clerk) PutAppend(key string, value string, op string) {
	ck.seqNo++
	args := PutAppendArgs{Key: key, Value: value, Op: op, ClientID: ck.clientID, SeqNo: ck.seqNo}
	for {
		reply := PutAppendReply{}
		ok := ck.servers[ck.leader].Call("KVServer.PutAppend", &args, &reply)
		if ok && reply.Err == OK {
			return
		}
		ck.leader = (ck.leader + 1) % len(ck.servers)
		time.Sleep(10 * time.Millisecond)
	}
}

# raft-mapreduce-kvstore

MIT 6.824 Distributed Systems — Labs 1–3 implementations in Go.

Implements MapReduce, Raft consensus, and a fault-tolerant key-value store from scratch.

## Prerequisites

- Go 1.21+
- Unix-like OS (Linux or macOS)
- Git

## Setup

```bash
git clone https://github.com/<your-username>/raft-mapreduce-kvstore.git
cd raft-mapreduce-kvstore
```

## Running MapReduce

```bash
cd main

# Build the word-count plugin
go build -buildmode=plugin -o wc.so ../mrapps/wc.go

# Run sequential (reference implementation)
go run mrsequential.go wc.so pg-*.txt

# Run distributed
go run mrcoordinator.go pg-*.txt &
go run mrworker.go wc.so
```

Or use the test script:

```bash
cd src/mr && bash test-mr.sh
```

## Running Raft Tests

```bash
cd src/raft

# Lab 2A: leader election
go test -run 2A -v

# Lab 2B: log replication
go test -run 2B -v

# Lab 2C: persistence
go test -run 2C -v

# Lab 2D: snapshots
go test -run 2D -v

# All Raft tests (suite takes ~150s; use 300s total timeout)
go test -v -count=1 -timeout 300s
```

## Running KV Store Tests

```bash
cd src/kvraft

# Basic correctness (Lab 4A)
go test -run 4A -v

# Fault tolerance (Lab 4B)
go test -run 4B -v

# Persistence (Lab 4C)
go test -run 4C -v

# Snapshots (Lab 4D)
go test -run 4D -v

# All tests
go test -v -count=1 -timeout 120s
```

## Architecture

### MapReduce
- Coordinator assigns map/reduce tasks to workers via RPC
- Workers poll for tasks, run user-defined Map/Reduce functions
- Intermediate files written atomically (temp file + rename)
- Timed-out tasks (>10s) are reassigned to new workers

### Raft
- Randomized election timeouts (300–600ms) prevent split votes
- Leader sends heartbeats every 100ms
- Log entries committed only after majority acknowledgment
- `currentTerm`, `votedFor`, `log[]` persisted before every RPC response
- Fast log backup using conflict term/index hints

### KV Store
- Built on Raft for consensus; all operations go through the Raft log
- Each client has a unique ID; requests carry monotonically increasing seqNos
- Server deduplicates by tracking the highest applied seqNo per client
- Snapshot triggered when Raft log exceeds `maxraftstate` bytes

## Demo

<!-- Add a screenshot of passing test output below -->
![Test Results](assets/demo.png)

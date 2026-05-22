.PHONY: all test-mr test-raft test-kvraft clean

all: test-mr test-raft test-kvraft

test-mr:
	@echo "=== Running MapReduce tests ==="
	cd src/mr && bash test-mr.sh

test-raft:
	@echo "=== Running Raft tests ==="
	cd src/raft && go test -v -count=1 -timeout 120s

test-kvraft:
	@echo "=== Running KV store tests ==="
	cd src/kvraft && go test -v -count=1 -timeout 120s

test-raft-2a:
	cd src/raft && go test -run 2A -v -count=1

test-raft-2b:
	cd src/raft && go test -run 2B -v -count=1

test-raft-2c:
	cd src/raft && go test -run 2C -v -count=1

test-raft-2d:
	cd src/raft && go test -run 2D -v -count=1

build-wc:
	cd src/main && go build -buildmode=plugin -o wc.so ../mrapps/wc.go

build-indexer:
	cd src/main && go build -buildmode=plugin -o indexer.so ../mrapps/indexer.go

build-crash:
	cd src/main && go build -buildmode=plugin -o crash.so ../mrapps/crash.go

clean:
	rm -f src/main/*.so src/main/mr-out-* src/main/mr-tmp-*

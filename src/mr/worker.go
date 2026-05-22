package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// KeyValue is produced by Map and consumed by Reduce.
type KeyValue struct {
	Key   string
	Value string
}

type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// Worker is called by mrworker.go once with the map/reduce plugin functions.
func Worker(mapf func(string, string) []KeyValue, reducef func(string, []string) string) {
	for {
		reply := callAssignTask()
		switch reply.Type {
		case MapTask:
			if !doMap(mapf, reply) {
				log.Printf("map task %d failed", reply.TaskID)
			} else {
				callReportDone(MapTask, reply.TaskID)
			}
		case ReduceTask:
			if !doReduce(reducef, reply) {
				log.Printf("reduce task %d failed", reply.TaskID)
			} else {
				callReportDone(ReduceTask, reply.TaskID)
			}
		case WaitTask:
			time.Sleep(200 * time.Millisecond)
		case DoneTask:
			return
		}
	}
}

func doMap(mapf func(string, string) []KeyValue, task TaskReply) bool {
	file, err := os.Open(task.Filename)
	if err != nil {
		log.Printf("cannot open %v: %v", task.Filename, err)
		return false
	}
	content, err := io.ReadAll(file)
	file.Close()
	if err != nil {
		log.Printf("cannot read %v: %v", task.Filename, err)
		return false
	}

	kva := mapf(task.Filename, string(content))

	// Partition into nReduce buckets and write intermediate files atomically.
	buckets := make([][]KeyValue, task.NReduce)
	for _, kv := range kva {
		r := ihash(kv.Key) % task.NReduce
		buckets[r] = append(buckets[r], kv)
	}

	for r, kvs := range buckets {
		tmpFile, err := os.CreateTemp("", "mr-map-tmp-")
		if err != nil {
			log.Printf("cannot create temp file: %v", err)
			return false
		}
		enc := json.NewEncoder(tmpFile)
		for _, kv := range kvs {
			if err := enc.Encode(&kv); err != nil {
				tmpFile.Close()
				os.Remove(tmpFile.Name())
				log.Printf("encode error: %v", err)
				return false
			}
		}
		tmpFile.Close()
		outname := intermediateFile(task.TaskID, r)
		if err := os.Rename(tmpFile.Name(), outname); err != nil {
			log.Printf("rename error: %v", err)
			return false
		}
	}
	return true
}

func doReduce(reducef func(string, []string) string, task TaskReply) bool {
	var kva []KeyValue
	for m := 0; m < task.NMap; m++ {
		fname := intermediateFile(m, task.TaskID)
		f, err := os.Open(fname)
		if err != nil {
			log.Printf("cannot open %v: %v", fname, err)
			return false
		}
		dec := json.NewDecoder(f)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			kva = append(kva, kv)
		}
		f.Close()
	}

	sort.Sort(ByKey(kva))

	tmpFile, err := os.CreateTemp("", "mr-reduce-tmp-")
	if err != nil {
		log.Printf("cannot create temp file: %v", err)
		return false
	}

	i := 0
	for i < len(kva) {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		output := reducef(kva[i].Key, values)
		fmt.Fprintf(tmpFile, "%v %v\n", kva[i].Key, output)
		i = j
	}
	tmpFile.Close()

	outname := fmt.Sprintf("mr-out-%d", task.TaskID)
	if err := os.Rename(tmpFile.Name(), outname); err != nil {
		log.Printf("rename error: %v", err)
		return false
	}
	return true
}

func intermediateFile(mapID, reduceID int) string {
	return fmt.Sprintf("mr-tmp-%d-%d", mapID, reduceID)
}

func callAssignTask() TaskReply {
	args := TaskArgs{}
	reply := TaskReply{}
	call("Coordinator.AssignTask", &args, &reply)
	return reply
}

func callReportDone(taskType TaskType, taskID int) {
	args := DoneArgs{Type: taskType, TaskID: taskID}
	reply := DoneReply{}
	call("Coordinator.ReportDone", &args, &reply)
}

func call(rpcname string, args interface{}, reply interface{}) bool {
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()
	err = c.Call(rpcname, args, reply)
	return err == nil
}

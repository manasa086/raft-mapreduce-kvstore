package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type taskState int

const (
	idle       taskState = iota
	inProgress taskState = iota
	completed  taskState = iota
)

const taskTimeout = 10 * time.Second

type task struct {
	state     taskState
	startTime time.Time
	filename  string // map tasks only
}

type Coordinator struct {
	mu          sync.Mutex
	mapTasks    []task
	reduceTasks []task
	nReduce     int
	phase       string // "map", "reduce", "done"
}

func (c *Coordinator) AssignTask(args *TaskArgs, reply *TaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	reply.NReduce = c.nReduce
	reply.NMap = len(c.mapTasks)

	if c.phase == "map" {
		for i := range c.mapTasks {
			t := &c.mapTasks[i]
			if t.state == idle || (t.state == inProgress && time.Since(t.startTime) > taskTimeout) {
				t.state = inProgress
				t.startTime = time.Now()
				reply.Type = MapTask
				reply.TaskID = i
				reply.Filename = t.filename
				return nil
			}
		}
		// All map tasks in-progress; tell worker to wait
		reply.Type = WaitTask
		return nil
	}

	if c.phase == "reduce" {
		for i := range c.reduceTasks {
			t := &c.reduceTasks[i]
			if t.state == idle || (t.state == inProgress && time.Since(t.startTime) > taskTimeout) {
				t.state = inProgress
				t.startTime = time.Now()
				reply.Type = ReduceTask
				reply.TaskID = i
				return nil
			}
		}
		reply.Type = WaitTask
		return nil
	}

	reply.Type = DoneTask
	return nil
}

func (c *Coordinator) ReportDone(args *DoneArgs, reply *DoneReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch args.Type {
	case MapTask:
		if args.TaskID >= 0 && args.TaskID < len(c.mapTasks) {
			c.mapTasks[args.TaskID].state = completed
		}
		if c.allCompleted(c.mapTasks) {
			c.phase = "reduce"
		}
	case ReduceTask:
		if args.TaskID >= 0 && args.TaskID < len(c.reduceTasks) {
			c.reduceTasks[args.TaskID].state = completed
		}
		if c.allCompleted(c.reduceTasks) {
			c.phase = "done"
		}
	}
	return nil
}

func (c *Coordinator) allCompleted(tasks []task) bool {
	for _, t := range tasks {
		if t.state != completed {
			return false
		}
	}
	return true
}

func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase == "done"
}

func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := &Coordinator{
		nReduce: nReduce,
		phase:   "map",
	}
	c.mapTasks = make([]task, len(files))
	for i, f := range files {
		c.mapTasks[i] = task{state: idle, filename: f}
	}
	c.reduceTasks = make([]task, nReduce)
	for i := range c.reduceTasks {
		c.reduceTasks[i] = task{state: idle}
	}

	c.server()
	return c
}

func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

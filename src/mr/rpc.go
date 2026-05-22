package mr

import (
	"os"
	"strconv"
)

type TaskType int

const (
	MapTask    TaskType = iota
	ReduceTask TaskType = iota
	WaitTask   TaskType = iota
	DoneTask   TaskType = iota
)

type TaskArgs struct{}

type TaskReply struct {
	Type     TaskType
	TaskID   int
	Filename string // for MapTask: input file
	NReduce  int
	NMap     int
}

type DoneArgs struct {
	Type   TaskType
	TaskID int
}

type DoneReply struct{}

func coordinatorSock() string {
	s := "/var/tmp/824-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}

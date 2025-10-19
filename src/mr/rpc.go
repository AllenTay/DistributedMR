package mr

// RPC definitions for MapReduce

import (
	"os"
	"strconv"
)

// Example to show how to declare arguments and reply for an RPC
type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// WorkStatus: Enum for worker status
type WorkStatus int

const (
	IDLE WorkStatus = iota
	START
	FINISH
)

// WorkType: Enum for task type
type WorkType int

const (
	MAP WorkType = iota
	REDUCE
)

// Work: Struct defining a map or reduce task
type Work struct {
	WorkType  WorkType // MAP or REDUCE
	Filename  string
	FileIndex int // This is a convention for mr-X index
	NMapWork  int // how many map files
	NReduce   int // how many reduce files
}

// WorkArgs: Arguments for requesting work
type WorkArgs struct {
	WorkerID int
}

// WorkReply: Reply containing task assignment
type WorkReply struct {
	HasWork bool
	Work    Work
	Term    int
}

// ReportArgs: Arguments for reporting task completion
type ReportArgs struct {
	Work Work
	Term int
}

// ReportReply: Reply indicating task completion success
type ReportReply struct {
	Success bool
}

// coordinatorSock: Generate unique socket name for coordinator
// Returns: Unix socket path
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
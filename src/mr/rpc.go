package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

type GetTaskArgs struct{}

type TaskType int

const (
	Map TaskType = iota
	Reduce
	Exit
	Wait
)

type GetTaskReply struct {
	Task     TaskType
	Id       int
	FileName string
	BucketId int
	NReduce  int
	NMap     int
}

type ReportTaskReply struct{}

type ReportTaskArgs struct {
	Task  TaskType
	State TaskState
	Id    int
}

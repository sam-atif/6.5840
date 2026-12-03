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

type TaskState int

const (
	Idle TaskState = iota
	InProgress
	Done
)

type Task struct {
	state     TaskState
	fileName  string
	startTime time.Time
}

type Coordinator struct {
	// Your definitions here.

	mapTasks    []Task
	reduceTasks []Task
	nReduce     int
	mu          sync.Mutex
}

// Your code here -- RPC handlers for the worker to call.

func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	isInProgress := false
	for id, task := range c.mapTasks {
		if task.state == Idle || (task.state == InProgress && time.Since(task.startTime) > 10*time.Second) {
			reply.Id = id
			reply.Task = Map
			reply.FileName = task.fileName
			reply.NReduce = c.nReduce
			c.mapTasks[id].state = InProgress
			c.mapTasks[id].startTime = time.Now()
			return nil
		} else if task.state == InProgress {
			isInProgress = true
		}
	}
	if isInProgress {
		reply.Task = Wait
		return nil
	}
	for id, task := range c.reduceTasks {
		if task.state == Idle || (task.state == InProgress && time.Since(task.startTime) > 10*time.Second) {
			reply.Id = id
			reply.Task = Reduce
			reply.BucketId = id
			reply.NReduce = c.nReduce
			reply.NMap = len(c.mapTasks)
			c.reduceTasks[id].state = InProgress
			c.reduceTasks[id].startTime = time.Now()
			return nil
		} else if task.state == InProgress {
			isInProgress = true
		}
	}
	if isInProgress {
		reply.Task = Wait
		return nil
	}
	reply.Task = Exit
	return nil
}

func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch args.Task {
	case Map:
		c.mapTasks[args.Id].state = Done
	case Reduce:
		c.reduceTasks[args.Id].state = Done
	}
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	ret := true
	c.mu.Lock()
	// Your code here.
	for _, t := range c.reduceTasks {
		if t.state != Done {
			ret = false
			break
		}
	}
	c.mu.Unlock()
	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{mapTasks: make([]Task, len(files)),
		reduceTasks: make([]Task, nReduce), nReduce: nReduce}

	for i, f := range files {
		c.mapTasks[i].fileName = f
	}

	c.server(sockname)
	return &c
}

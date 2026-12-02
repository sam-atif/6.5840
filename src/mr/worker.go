package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"os"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	// Your worker implementation here.

	for {
		args := GetTaskArgs{}

		reply := GetTaskReply{}

		ok := call("Coordinator.GetTask", &args, &reply)
		if ok {
			fmt.Printf("%+v\n", reply)
			switch reply.Task {
			case Exit:
				fmt.Printf("exit!\n")
				return
			case Wait:
				time.Sleep(time.Second)
			case Map:
				doMap(reply, mapf)
				reportTask(reply)
			}
		} else {
			fmt.Printf("call failed!\n")
			break
		}
	}

	// uncomment to send the Example RPC to the coordinator.
	//CallExample()

}

func reportTask(reply GetTaskReply) {
	args := ReportTaskArgs{}
	reportReply := ReportTaskReply{}
	args.Id = reply.Id
	args.Task = Map
	ok := call("Coordinator.ReportTask", &args, &reportReply)
	if !ok {
		fmt.Printf("call failed!\n")
	}
}

func doMap(reply GetTaskReply, mapf func(string, string) []KeyValue) {
	content, err := os.ReadFile(reply.FileName)
	checkError(err)
	kv := mapf(reply.FileName, string(content))

	buckets := make([][]KeyValue, reply.NReduce)
	for _, v := range kv {
		bucket := ihash(v.Key) % reply.NReduce
		buckets[bucket] = append(buckets[bucket], v)
	}

	for b, v := range buckets {
		f, err := os.Create(fmt.Sprintf("mr-%d-%d", reply.Id, b))
		checkError(err)
		err = json.NewEncoder(f).Encode(v)
		checkError(err)
		f.Close()
	}
}

func checkError(e error) {
	if e != nil {
		panic(e)
	}
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}

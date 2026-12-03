package mr

import (
	"cmp"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"os"
	"slices"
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
			//fmt.Printf("%+v\n", reply)
			switch reply.Task {
			case Exit:
				//fmt.Printf("exit!\n")
				return
			case Wait:
				time.Sleep(time.Second)
			case Map:
				doMap(reply, mapf)
				reportTask(reply)
			case Reduce:
				doReduce(reply, reducef)
				reportTask(reply)
			}
		} else {
			fmt.Printf("call failed!\n")
			break
		}
	}
}

func doReduce(reply GetTaskReply, reducef func(string, []string) string) {
	var kv []KeyValue
	for i := 0; i < reply.NMap; i++ {
		file, err := os.Open(fmt.Sprintf("mr-%d-%d", i, reply.BucketId))
		checkError(err)
		var tmp []KeyValue
		err = json.NewDecoder(file).Decode(&tmp)
		checkError(err)
		kv = append(kv, tmp...)
		file.Close()
	}

	slices.SortFunc(kv, func(a, b KeyValue) int {
		return cmp.Compare(a.Key, b.Key)
	})

	i := 0
	f, err := os.CreateTemp(".", fmt.Sprintf("tmp-mr-out-%d", reply.BucketId))
	checkError(err)
	for i < len(kv) {
		j := i + 1
		for j < len(kv) && kv[j].Key == kv[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kv[k].Value)
		}
		output := reducef(kv[i].Key, values)
		fmt.Fprintf(f, "%v %v\n", kv[i].Key, output)
		i = j
	}
	err = f.Close()
	checkError(err)
	err = os.Rename(f.Name(), fmt.Sprintf("mr-out-%d", reply.BucketId))
	checkError(err)
}

func reportTask(reply GetTaskReply) {
	args := ReportTaskArgs{}
	reportReply := ReportTaskReply{}
	args.Id = reply.Id
	args.Task = reply.Task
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
		f, err := os.CreateTemp(".", fmt.Sprintf("tmp-mr-%d-%d", reply.Id, b))
		checkError(err)
		err = json.NewEncoder(f).Encode(v)
		checkError(err)
		err = f.Close()
		checkError(err)
		err = os.Rename(f.Name(), fmt.Sprintf("mr-%d-%d", reply.Id, b))
		checkError(err)
	}
}

func checkError(e error) {
	if e != nil {
		panic(e)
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

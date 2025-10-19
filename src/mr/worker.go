package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io/ioutil"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// ByKey: Type for sorting key/value pairs by key
type ByKey []KeyValue

// Len: Return length of ByKey slice for sorting
func (a ByKey) Len() int { return len(a) }

// Swap: Swap elements at indices i and j for sorting
func (a ByKey) Swap(i, j int) { a[i], a[j] = a[j], a[i] }

// Less: Compare keys at indices i and j for sorting
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// KeyValue: Struct for intermediate data
type KeyValue struct {
	Key   string
	Value string
}

// ihash: Hash function to determine reduce partition
// Args: key string
// Returns: hash value for sharding
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// Worker: Main worker function that repeatedly fetches and executes tasks
// Args: mapf and reducef functions
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	for {
		r := CallGetWok()
		if !r.HasWork {
			time.Sleep(3 * time.Second)
			continue
		}

		switch r.Work.WorkType {
		case MAP:
			DoMapWork(r.Work, mapf, r.Term)
		case REDUCE:
			DoReduceWork(r.Work, reducef, r.Term)
		}
	}
}

// DoReduceWork: Execute a reduce task
// Args: work description, reduce function, and task term
func DoReduceWork(work Work, reducef func(string, []string) string, term int) {
	fileIndex := work.FileIndex
	intermediate := []KeyValue{}

	for i := 0; i < work.NMapWork; i++ {
		filename := fmt.Sprintf("mr-%d-%d", i, fileIndex)
		file, err := os.Open(filename)

		if err != nil {
			log.Fatalf("cannot open %v", filename)
		}

		dec := json.NewDecoder(file)

		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			intermediate = append(intermediate, kv)
		}
		file.Close()
	}

	sort.Sort(ByKey(intermediate))

	oname := fmt.Sprintf("mr-out-%d", fileIndex)
	ofile, _ := ioutil.TempFile(".", oname)

	i := 0
	for i < len(intermediate) {
		j := i + 1
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}
		output := reducef(intermediate[i].Key, values)

		fmt.Fprintf(ofile, "%v %v\n", intermediate[i].Key, output)

		i = j
	}

	os.Rename(ofile.Name(), oname)

	CallReport(work, term)
}

// DoMapWork: Execute a map task
// Args: work description, map function, and task term
func DoMapWork(work Work, mapf func(string, string) []KeyValue, term int) {
	filename := work.Filename

	file, err := os.Open(filename)
	if err != nil {
		log.Fatalf("cannot open %v", filename)
	}

	content, err := ioutil.ReadAll(file)

	if err != nil {
		log.Fatalf("cannot read %v", filename)
	}

	file.Close()

	kva := mapf(work.Filename, string(content))

	for i := 0; i < work.NReduce; i++ {
		imtFilename := fmt.Sprintf("mr-%d-%d", work.FileIndex, i)

		imtFile, err := ioutil.TempFile(".", imtFilename)

		enc := json.NewEncoder(imtFile)

		if err != nil {
			log.Fatalf("cannot create %v", imtFilename)
		}

		for _, kv := range kva {
			hash := ihash(kv.Key) % work.NReduce
			if hash == i {
				err := enc.Encode(&kv)
				if err != nil {
					log.Fatalf("cannot encode %v", kv)
				}
			}
		}

		imtFile.Close()

		os.Rename(imtFile.Name(), imtFilename)
	}

	CallReport(work, term)
}

// CallReport: Report task completion to coordinator
// Args: work description and term
func CallReport(w Work, term int) {
	args := ReportArgs{
		Work: w,
		Term: term,
	}
	reply := ReportReply{}
	ok := call("Coordinator.CallReport", &args, &reply)

	if !ok {
		fmt.Printf("call failed!\n")
	}
}

// CallGetWok: Request work from coordinator
// Returns: WorkReply containing task information
func CallGetWok() WorkReply {
	args := WorkArgs{}
	reply := WorkReply{}
	ok := call("Coordinator.CallGetWork", &args, &reply)

	if !ok {
		fmt.Printf("call failed!\n")
	}

	return reply
}

// CallExample: Example function to demonstrate RPC
func CallExample() {
	args := ExampleArgs{}
	args.X = 99

	reply := ExampleReply{}

	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// call: Send an RPC request and wait for response
// Args: RPC name, request arguments, and reply structure
// Returns: true if successful, false otherwise
func call(rpcname string, args interface{}, reply interface{}) bool {
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}